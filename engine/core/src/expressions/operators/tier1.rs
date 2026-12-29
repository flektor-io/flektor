use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use hashlink::LruCache;
use hmac::{Hmac, KeyInit, Mac};
use regex::{Regex, RegexBuilder};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256, Sha512};
use sha3::Sha3_256;
use std::array::from_fn as ArrayFromFn;
use std::borrow::Cow as BorrowCow;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::io::{Result as IoResult, Write};
use std::sync::{Arc, Mutex, OnceLock};

use crate::{
    AggregateEvaluator, Env, EvaluationBudget, ExprError, JsonValue, Numeric, NumericRoundingMode,
    OperatorId, PathSegments,
};
use flektor_contracts::domain::utils::{MAX_ARRAY_ITEMS, MAX_DEPTH};

use super::weighted_pick_weight_total;

const MAX_REGEX_PATTERN_BYTES: usize = 4_096;
const MAX_REGEX_TEXT_BYTES: usize = 1_048_576;
const REGEX_COMPILE_SIZE_LIMIT: usize = 1_048_576;
const REGEX_CACHE_CAPACITY: usize = 128;
const MAX_JSON_BYTES: usize = 4 * 1024 * 1024;

static DYNAMIC_REGEX_CACHE: OnceLock<Mutex<LruCache<String, Arc<Regex>>>> = OnceLock::new();

pub(super) type CompiledRegex = Arc<Regex>;

pub(super) struct RawOperatorInput<'a> {
    id: OperatorId,
    raw: &'a Value,
    budget: &'a mut EvaluationBudget,
}

impl<'a> RawOperatorInput<'a> {
    pub(super) fn new(id: OperatorId, raw: &'a Value, budget: &'a mut EvaluationBudget) -> Self {
        Self { id, raw, budget }
    }
}

fn text_count(value: &Value, operator: &str) -> Result<usize, ExprError> {
    value
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| ExprError::msg(format!("{operator} count must be a nonnegative integer")))
}

fn value_bytes<'a>(value: &'a Value, operator: &str) -> Result<Cow<'a, [u8]>, ExprError> {
    match value {
        Value::String(text) => Ok(Cow::Borrowed(text.as_bytes())),
        Value::Array(items) if items.len() <= MAX_ARRAY_ITEMS => {
            let mut bytes = Vec::with_capacity(items.len());
            for item in items {
                let byte = item
                    .as_u64()
                    .and_then(|value| u8::try_from(value).ok())
                    .ok_or_else(|| {
                        ExprError::msg(format!("{operator} expects byte values from 0 to 255"))
                    })?;
                bytes.push(byte);
            }
            Ok(Cow::Owned(bytes))
        }
        Value::Array(items) => Err(ExprError::CollectionTooLarge {
            operator: operator.into(),
            items: items.len(),
            limit: MAX_ARRAY_ITEMS,
        }),
        _ => Err(ExprError::msg(format!(
            "{operator} expects text or a byte array"
        ))),
    }
}

fn byte_array(bytes: &[u8], budget: &mut EvaluationBudget) -> Result<Value, ExprError> {
    if bytes.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$decode".into(),
            items: bytes.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let mut output_bytes = 2usize;
    let mut first = true;
    for byte in bytes {
        let value = Value::Number(Number::from(*byte));
        budget.ensure_output_array_append(&mut output_bytes, first, &value)?;
        first = false;
    }
    budget.charge_steps(bytes.len())?;
    Ok(Value::Array(
        bytes
            .iter()
            .copied()
            .map(Number::from)
            .map(Value::Number)
            .collect(),
    ))
}

fn canonical_bytes(
    value: &Value,
    budget: &mut EvaluationBudget,
    operator: &str,
) -> Result<Vec<u8>, ExprError> {
    validate_json_bounds(value, 0, operator)?;
    budget.ensure_output_size(value)?;
    let bytes = serde_json::to_vec(&JsonValue::canonicalize_json(value))
        .map_err(|_| ExprError::msg("canonical JSON serialization failed"))?;
    budget.charge_steps(bytes.len())?;
    Ok(bytes)
}

fn validate_json_bounds(value: &Value, depth: usize, operator: &str) -> Result<(), ExprError> {
    if depth > MAX_DEPTH {
        return Err(ExprError::msg(format!(
            "{operator} input exceeds its depth limit"
        )));
    }
    match value {
        Value::Array(items) => {
            if items.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.into(),
                    items: items.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            for item in items {
                validate_json_bounds(item, depth + 1, operator)?;
            }
        }
        Value::Object(fields) => {
            if fields.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.into(),
                    items: fields.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            for item in fields.values() {
                validate_json_bounds(item, depth + 1, operator)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn json_depth_within_limit(text: &str) -> bool {
    let mut depth = 0usize;
    let mut maximum = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for byte in text.bytes() {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                maximum = maximum.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    maximum <= MAX_DEPTH
}

fn percent_encode(
    text: &str,
    preserve_slash: bool,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    budget.charge_steps(text.len())?;
    let output_size = text
        .bytes()
        .try_fold(2usize, |length, byte| {
            let unreserved =
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~');
            let preserved = preserve_slash && byte == b'/';
            length.checked_add(if unreserved || preserved { 1 } else { 3 })
        })
        .ok_or(ExprError::OutputSizeOverflow)?;
    budget.ensure_output_bytes(output_size)?;
    let mut output = String::with_capacity(output_size.saturating_sub(2));
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'.' | b'_' | b'~')
            || (preserve_slash && byte == b'/')
        {
            output.push(char::from(byte));
        } else {
            output.push('%');
            output.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            output.push(char::from(b"0123456789ABCDEF"[(byte & 0x0F) as usize]));
        }
    }
    Ok(Value::String(output))
}

fn percent_decode(
    text: &str,
    preserve_encoded_slash: bool,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let bytes = text.as_bytes();
    budget.charge_steps(bytes.len())?;
    let mut output_size = 2usize;
    let mut sizing_index = 0usize;
    while sizing_index < bytes.len() {
        let byte = if bytes[sizing_index] == b'%' {
            let high = bytes
                .get(sizing_index + 1)
                .and_then(|byte| hex_nibble(*byte));
            let low = bytes
                .get(sizing_index + 2)
                .and_then(|byte| hex_nibble(*byte));
            let (Some(high), Some(low)) = (high, low) else {
                return Err(ExprError::msg(
                    "URL text contains an invalid percent escape",
                ));
            };
            sizing_index += 3;
            (high << 4) | low
        } else {
            let byte = bytes[sizing_index];
            sizing_index += 1;
            byte
        };
        let escaped_size = if preserve_encoded_slash && byte == b'/' {
            3
        } else {
            match byte {
                b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 0x08 | 0x0c => 2,
                0..=0x1f => 6,
                _ => 1,
            }
        };
        output_size = output_size
            .checked_add(escaped_size)
            .ok_or(ExprError::OutputSizeOverflow)?;
    }
    budget.ensure_output_bytes(output_size)?;
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = bytes.get(index + 1).and_then(|byte| hex_nibble(*byte));
            let low = bytes.get(index + 2).and_then(|byte| hex_nibble(*byte));
            let (Some(high), Some(low)) = (high, low) else {
                return Err(ExprError::msg(
                    "URL text contains an invalid percent escape",
                ));
            };
            let decoded = (high << 4) | low;
            if preserve_encoded_slash && decoded == b'/' {
                output.extend_from_slice(b"%2F");
            } else {
                output.push(decoded);
            }
            index += 3;
        } else {
            output.push(bytes[index]);
            index += 1;
        }
    }
    let output =
        String::from_utf8(output).map_err(|_| ExprError::msg("URL text is not valid UTF-8"))?;
    Ok(Value::String(output))
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

struct JsonTextStringSize {
    escaped_bytes: usize,
    overflowed: bool,
}

impl Write for JsonTextStringSize {
    fn write(&mut self, bytes: &[u8]) -> IoResult<usize> {
        for byte in bytes {
            let escaped = match byte {
                b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 0x08 | 0x0c => 2,
                0..=0x1f => 6,
                _ => 1,
            };
            match self.escaped_bytes.checked_add(escaped) {
                Some(size) => self.escaped_bytes = size,
                None => self.overflowed = true,
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

fn json_string_output_size(value: &Value) -> Result<usize, ExprError> {
    let mut size = JsonTextStringSize {
        escaped_bytes: 2,
        overflowed: false,
    };
    serde_json::to_writer(&mut size, value)
        .map_err(|_| ExprError::msg("canonical JSON serialization failed"))?;
    if size.overflowed {
        return Err(ExprError::OutputSizeOverflow);
    }
    Ok(size.escaped_bytes)
}

pub(super) fn compile_regex(pattern: &str) -> Result<CompiledRegex, ExprError> {
    if pattern.len() > MAX_REGEX_PATTERN_BYTES {
        return Err(ExprError::msg(
            "regular expression pattern exceeds its byte limit",
        ));
    }
    let cache = DYNAMIC_REGEX_CACHE.get_or_init(|| Mutex::new(LruCache::new(REGEX_CACHE_CAPACITY)));
    if let Some(regex) = cache
        .lock()
        .map_err(|_| ExprError::msg("regular expression cache is unavailable"))?
        .get(pattern)
        .cloned()
    {
        return Ok(regex);
    }
    let regex = Arc::new(
        RegexBuilder::new(pattern)
            .size_limit(REGEX_COMPILE_SIZE_LIMIT)
            .dfa_size_limit(REGEX_COMPILE_SIZE_LIMIT)
            .build()
            .map_err(|_| ExprError::msg("invalid or unsupported regular expression"))?,
    );
    let mut cache = cache
        .lock()
        .map_err(|_| ExprError::msg("regular expression cache is unavailable"))?;
    cache.insert(pattern.to_owned(), Arc::clone(&regex));
    Ok(regex)
}

pub(super) fn evaluate_regex(input: RawOperatorInput<'_>) -> Result<Value, ExprError> {
    evaluate_regex_with_compiled(input, None)
}

pub(super) fn evaluate_regex_with_compiled(
    input: RawOperatorInput<'_>,
    compiled: Option<&CompiledRegex>,
) -> Result<Value, ExprError> {
    let RawOperatorInput { id, raw, budget } = input;
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let pattern =
        object
            .get("pattern")
            .and_then(Value::as_str)
            .ok_or(ExprError::OperatorField {
                operator,
                field: "pattern".into(),
                issue: "must be a string",
            })?;
    let value = object
        .get("value")
        .and_then(Value::as_str)
        .ok_or(ExprError::OperatorField {
            operator,
            field: "value".into(),
            issue: "must be a string",
        })?;
    if value.len() > MAX_REGEX_TEXT_BYTES {
        return Err(ExprError::msg(
            "regular expression text exceeds its byte limit",
        ));
    }
    budget.charge_steps(value.len().max(1))?;
    let regex = match compiled {
        Some(regex) => Arc::clone(regex),
        None => compile_regex(pattern)?,
    };
    if id == OperatorId::RegexTest {
        return Ok(Value::Bool(regex.is_match(value)));
    }
    let Some(captures) = regex.captures(value) else {
        return Ok(Value::Null);
    };
    let whole = captures
        .get(0)
        .ok_or_else(|| ExprError::msg("regular expression match is unavailable"))?;
    let index_value = Value::Number(Number::from(value[..whole.start()].chars().count() as u64));
    let mut groups_bytes = 2usize;
    for (index, capture) in captures.iter().enumerate() {
        if let Some(capture) = capture {
            budget.ensure_output_object_string_append(
                &mut groups_bytes,
                index == 0,
                &index.to_string(),
                capture.as_str(),
            )?;
        } else {
            budget.ensure_output_object_append(
                &mut groups_bytes,
                index == 0,
                &index.to_string(),
                &Value::Null,
            )?;
        }
    }
    for name in regex.capture_names().flatten() {
        if let Some(capture) = captures.name(name) {
            budget.ensure_output_object_string_append(
                &mut groups_bytes,
                false,
                name,
                capture.as_str(),
            )?;
        } else {
            budget.ensure_output_object_append(&mut groups_bytes, false, name, &Value::Null)?;
        }
    }
    let mut groups = Map::new();
    for (index, capture) in captures.iter().enumerate() {
        groups.insert(
            index.to_string(),
            capture.map_or(Value::Null, |capture| {
                Value::String(capture.as_str().to_owned())
            }),
        );
    }
    for name in regex.capture_names().flatten() {
        groups.insert(
            name.to_owned(),
            captures.name(name).map_or(Value::Null, |capture| {
                Value::String(capture.as_str().to_owned())
            }),
        );
    }
    let groups = Value::Object(groups);
    let mut output_bytes = 2usize;
    budget.ensure_output_object_string_append(&mut output_bytes, true, "match", whole.as_str())?;
    budget.ensure_output_object_append(&mut output_bytes, false, "index", &index_value)?;
    budget.ensure_output_object_append(&mut output_bytes, false, "groups", &groups)?;
    let mut result = Map::new();
    result.insert("match".into(), Value::String(whole.as_str().to_owned()));
    result.insert("index".into(), index_value);
    result.insert("groups".into(), groups);
    let result = Value::Object(result);
    Ok(result)
}

pub(super) fn evaluate_numeric_object(id: OperatorId, raw: &Value) -> Result<Value, ExprError> {
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let number_field = |name: &str| -> Result<Numeric, ExprError> {
        let value = object.get(name).ok_or_else(|| ExprError::OperatorField {
            operator,
            field: name.into(),
            issue: "is required",
        })?;
        Numeric::parse(0, value)
    };
    let scale = |default: i32| -> Result<i32, ExprError> {
        object
            .get("scale")
            .map(|value| {
                value
                    .as_i64()
                    .and_then(|value| i32::try_from(value).ok())
                    .filter(|value| value.unsigned_abs() <= 38)
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "scale".into(),
                        issue: "must be an integer between -38 and 38",
                    })
            })
            .transpose()
            .map(|value| value.unwrap_or(default))
    };
    let rounding = |default: NumericRoundingMode| -> Result<NumericRoundingMode, ExprError> {
        object
            .get("mode")
            .map(|value| {
                value
                    .as_str()
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "mode".into(),
                        issue: "must be a named rounding mode",
                    })
                    .and_then(NumericRoundingMode::parse)
            })
            .transpose()
            .map(|value| value.unwrap_or(default))
    };
    match id {
        OperatorId::Div => {
            let left = number_field("left")?;
            let right = number_field("right")?;
            if right.compare(&Numeric::Integer(0)).is_eq() {
                return Err(ExprError::msg("$div divisor must be nonzero"));
            }
            let precision = object
                .get("precision")
                .map(|value| {
                    value
                        .as_u64()
                        .and_then(|value| u32::try_from(value).ok())
                        .filter(|value| *value <= 38)
                        .ok_or(ExprError::OperatorField {
                            operator,
                            field: "precision".into(),
                            issue: "must be an integer between 0 and 38",
                        })
                })
                .transpose()?
                .unwrap_or(18);
            let mode = rounding(NumericRoundingMode::HalfEven)?;
            Ok(left
                .checked_div(&right, precision, mode)?
                .exact_json_value())
        }
        OperatorId::Ceil | OperatorId::Floor | OperatorId::Round | OperatorId::Trunc => {
            let value = number_field("value")?;
            let scale = scale(0)?;
            let mode = match id {
                OperatorId::Ceil => NumericRoundingMode::Ceiling,
                OperatorId::Floor => NumericRoundingMode::Floor,
                OperatorId::Trunc => NumericRoundingMode::TowardZero,
                OperatorId::Round => rounding(NumericRoundingMode::HalfEven)?,
                _ => unreachable!(),
            };
            Ok(value
                .checked_round_to_scale(scale, mode)?
                .exact_json_value())
        }
        _ => Err(ExprError::UnknownOperator {
            operator: operator.into(),
        }),
    }
}

pub(super) fn evaluate_text_object(input: RawOperatorInput<'_>) -> Result<Value, ExprError> {
    let RawOperatorInput { id, raw, budget } = input;
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let text_field = |name: &str| -> Result<&str, ExprError> {
        object
            .get(name)
            .and_then(Value::as_str)
            .ok_or(ExprError::OperatorField {
                operator,
                field: name.into(),
                issue: "must be a string",
            })
    };
    match id {
        OperatorId::Substring | OperatorId::SubstringBytes => {
            let value = text_field("value")?;
            budget.charge_steps(value.len())?;
            let start = object
                .get("start")
                .map(|value| text_count(value, operator))
                .transpose()?
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "start".into(),
                    issue: "is required",
                })?;
            let count = object
                .get("count")
                .map(|value| text_count(value, operator))
                .transpose()?;
            let slice = if id == OperatorId::Substring {
                let char_count = value.chars().count();
                if start >= char_count {
                    ""
                } else {
                    let start_byte = value
                        .char_indices()
                        .nth(start)
                        .map_or(value.len(), |(index, _)| index);
                    let count = count.unwrap_or(char_count - start).min(char_count - start);
                    let end_byte = value[start_byte..]
                        .char_indices()
                        .nth(count)
                        .map_or(value.len(), |(index, _)| start_byte + index);
                    &value[start_byte..end_byte]
                }
            } else {
                if start > value.len() || !value.is_char_boundary(start) {
                    return Err(ExprError::msg(
                        "byte index is not a UTF-8 character boundary",
                    ));
                }
                let end = start
                    .saturating_add(count.unwrap_or(value.len()))
                    .min(value.len());
                if !value.is_char_boundary(end) {
                    return Err(ExprError::msg(
                        "byte index is not a UTF-8 character boundary",
                    ));
                }
                &value[start..end]
            };
            budget.ensure_output_string_parts([slice])?;
            Ok(Value::String(slice.to_owned()))
        }
        OperatorId::Split => {
            let value = text_field("value")?;
            let separator = text_field("separator")?;
            let limit = object
                .get("limit")
                .map(|value| text_count(value, operator))
                .transpose()?
                .unwrap_or(MAX_ARRAY_ITEMS);
            if limit == 0 {
                return Ok(Value::Array(Vec::new()));
            }
            let pieces = value.split(separator).take(limit.saturating_add(1));
            let mut output_bytes = 2usize;
            let mut count = 0usize;
            for piece in pieces {
                if count == limit || count == MAX_ARRAY_ITEMS {
                    return Err(ExprError::msg("$split result exceeds its item limit"));
                }
                budget.ensure_output_array_string_append(&mut output_bytes, count == 0, piece)?;
                count += 1;
            }
            budget.charge_steps(value.len().saturating_add(count))?;
            let mut output = Vec::with_capacity(count);
            output.extend(
                value
                    .split(separator)
                    .take(count)
                    .map(|part| Value::String(part.to_owned())),
            );
            Ok(Value::Array(output))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: operator.into(),
        }),
    }
}

pub(super) fn evaluate_encoding_object(input: RawOperatorInput<'_>) -> Result<Value, ExprError> {
    let RawOperatorInput { id, raw, budget } = input;
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let value = object.get("value").ok_or(ExprError::OperatorField {
        operator,
        field: "value".into(),
        issue: "is required",
    })?;
    let variant = object
        .get("variant")
        .and_then(Value::as_str)
        .unwrap_or("standard");
    let url_safe = match variant {
        "standard" => false,
        "url" => true,
        _ => return Err(ExprError::msg("base64 variant must be standard or url")),
    };
    let padded = object
        .get("padding")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if id == OperatorId::Base64Encode {
        let bytes = value_bytes(value, operator)?;
        budget.charge_steps(bytes.len())?;
        let groups = bytes.len() / 3;
        let remainder = bytes.len() % 3;
        let encoded_length = groups
            .checked_mul(4)
            .and_then(|length| {
                length.checked_add(if remainder == 0 {
                    0
                } else if padded {
                    4
                } else {
                    remainder + 1
                })
            })
            .ok_or(ExprError::OutputSizeOverflow)?;
        budget.ensure_output_bytes(encoded_length.saturating_add(2))?;
        let encoded = match (url_safe, padded) {
            (false, true) => STANDARD.encode(bytes.as_ref()),
            (false, false) => STANDARD_NO_PAD.encode(bytes.as_ref()),
            (true, true) => URL_SAFE.encode(bytes.as_ref()),
            (true, false) => URL_SAFE_NO_PAD.encode(bytes.as_ref()),
        };
        return Ok(Value::String(encoded));
    }
    let encoded = value.as_str().ok_or(ExprError::OperatorField {
        operator,
        field: "value".into(),
        issue: "must be a base64 string",
    })?;
    if encoded.len() > MAX_JSON_BYTES {
        return Err(ExprError::msg("base64 input exceeds its byte limit"));
    }
    budget.charge_steps(encoded.len())?;
    if encoded.len().saturating_mul(3) / 4 > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: operator.into(),
            items: encoded.len().saturating_mul(3) / 4,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let decoded = match (url_safe, padded) {
        (false, true) => STANDARD.decode(encoded),
        (false, false) => STANDARD_NO_PAD.decode(encoded),
        (true, true) => URL_SAFE.decode(encoded),
        (true, false) => URL_SAFE_NO_PAD.decode(encoded),
    }
    .map_err(|_| ExprError::msg("invalid base64 input"))?;
    byte_array(&decoded, budget)
}

pub(super) fn evaluate_path_object(input: RawOperatorInput<'_>) -> Result<Value, ExprError> {
    let RawOperatorInput { id, raw, budget } = input;
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let source = object.get("from").ok_or(ExprError::OperatorField {
        operator,
        field: "from".into(),
        issue: "is required",
    })?;
    let path = object
        .get("path")
        .and_then(Value::as_str)
        .ok_or(ExprError::OperatorField {
            operator,
            field: "path".into(),
            issue: "must be a string",
        })?;
    PathSegments::validate_segments(path).map_err(|_| ExprError::OperatorField {
        operator,
        field: "path".into(),
        issue: "contains an invalid path",
    })?;
    budget.charge_steps(path.len())?;
    match id {
        OperatorId::Has => Ok(Value::Bool(PathSegments::lookup_path(source, path).is_ok())),
        OperatorId::Get => {
            let value = PathSegments::lookup_path(source, path)
                .ok()
                .or_else(|| object.get("default"));
            match value {
                Some(value) => {
                    budget.ensure_output_size(value)?;
                    Ok(value.clone())
                }
                None => Ok(Value::Null),
            }
        }
        _ => Err(ExprError::UnknownOperator {
            operator: operator.into(),
        }),
    }
}

pub(super) fn evaluate_collection_object(input: RawOperatorInput<'_>) -> Result<Value, ExprError> {
    let RawOperatorInput { id, raw, budget } = input;
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let source = object
        .get("from")
        .and_then(Value::as_array)
        .ok_or(ExprError::OperatorField {
            operator,
            field: "from".into(),
            issue: "must resolve to an array",
        })?;
    if source.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: operator.into(),
            items: source.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    match id {
        OperatorId::Take | OperatorId::Drop => {
            let count = object
                .get("count")
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "count".into(),
                    issue: "is required",
                })
                .and_then(|value| text_count(value, operator))?;
            let start = if id == OperatorId::Drop {
                count.min(source.len())
            } else {
                0
            };
            let end = if id == OperatorId::Take {
                count.min(source.len())
            } else {
                source.len()
            };
            let selected = &source[start..end];
            budget.charge_steps(selected.len())?;
            budget.ensure_output_array(selected.iter())?;
            Ok(Value::Array(selected.to_vec()))
        }
        OperatorId::Flatten => {
            let depth = object
                .get("depth")
                .map(|value| text_count(value, operator))
                .transpose()?
                .unwrap_or(1);
            if depth > MAX_DEPTH {
                return Err(ExprError::msg(
                    "$flatten depth exceeds the expression limit",
                ));
            }
            let mut serialized_bytes = 2usize;
            let mut item_count = 0usize;
            for item in source {
                flatten_preflight(item, depth, budget, &mut serialized_bytes, &mut item_count)?;
            }
            let mut output = Vec::with_capacity(item_count);
            for item in source {
                flatten_collect(item, depth, &mut output);
            }
            Ok(Value::Array(output))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: operator.into(),
        }),
    }
}

fn flatten_preflight(
    value: &Value,
    depth: usize,
    budget: &mut EvaluationBudget,
    serialized_bytes: &mut usize,
    item_count: &mut usize,
) -> Result<(), ExprError> {
    budget.charge_steps(1)?;
    if depth > 0
        && let Some(items) = value.as_array()
    {
        for item in items {
            flatten_preflight(item, depth - 1, budget, serialized_bytes, item_count)?;
        }
        return Ok(());
    }
    if *item_count >= MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$flatten".into(),
            items: item_count.saturating_add(1),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    budget.ensure_output_array_append(serialized_bytes, *item_count == 0, value)?;
    *item_count += 1;
    Ok(())
}

fn flatten_collect(value: &Value, depth: usize, output: &mut Vec<Value>) {
    if depth > 0
        && let Some(items) = value.as_array()
    {
        for item in items {
            flatten_collect(item, depth - 1, output);
        }
        return;
    }
    output.push(value.clone());
}

pub(super) fn evaluate_concat_arrays(
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let arrays = raw.as_array().ok_or(ExprError::OperatorArity {
        operator: "$concatArrays",
        expected: "an array of array arguments",
    })?;
    let mut total = 0usize;
    for array in arrays {
        let items = array
            .as_array()
            .ok_or(ExprError::msg("$concatArrays arguments must be arrays"))?;
        total = total
            .checked_add(items.len())
            .ok_or(ExprError::OutputSizeOverflow)?;
        if total > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$concatArrays".into(),
                items: total,
                limit: MAX_ARRAY_ITEMS,
            });
        }
    }
    let mut output_bytes = 2usize;
    let mut first = true;
    for array in arrays {
        for item in array.as_array().into_iter().flatten() {
            budget.ensure_output_array_append(&mut output_bytes, first, item)?;
            first = false;
        }
    }
    budget.charge_steps(total)?;
    let mut output = Vec::with_capacity(total);
    for array in arrays {
        output.extend(array.as_array().into_iter().flatten().cloned());
    }
    Ok(Value::Array(output))
}

pub(super) fn evaluate_hash_object(input: RawOperatorInput<'_>) -> Result<Value, ExprError> {
    let RawOperatorInput { id, raw, budget } = input;
    let operator = id.name();
    let object = raw.as_object().ok_or(ExprError::OperatorField {
        operator,
        field: "<object>".into(),
        issue: "must be an object",
    })?;
    let result = match id {
        OperatorId::Hmac => {
            let algorithm = object.get("algorithm").and_then(Value::as_str).ok_or(
                ExprError::OperatorField {
                    operator,
                    field: "algorithm".into(),
                    issue: "must be a string",
                },
            )?;
            let key =
                object
                    .get("key")
                    .and_then(Value::as_str)
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "key".into(),
                        issue: "must resolve to a string secret",
                    })?;
            let value = object.get("value").ok_or(ExprError::OperatorField {
                operator,
                field: "value".into(),
                issue: "is required",
            })?;
            let digest_bytes = match algorithm {
                "sha256" => 64,
                "sha512" => 128,
                _ => return Err(ExprError::msg("HMAC algorithm must be sha256 or sha512")),
            };
            budget.ensure_output_bytes(digest_bytes + 2)?;
            let canonical = canonical_bytes(value, budget, id.name())?;
            let digest = match algorithm {
                "sha256" => {
                    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes())
                        .map_err(|_| ExprError::msg("invalid HMAC key"))?;
                    mac.update(&canonical);
                    hex::encode(mac.finalize().into_bytes())
                }
                "sha512" => {
                    let mut mac = Hmac::<Sha512>::new_from_slice(key.as_bytes())
                        .map_err(|_| ExprError::msg("invalid HMAC key"))?;
                    mac.update(&canonical);
                    hex::encode(mac.finalize().into_bytes())
                }
                _ => return Err(ExprError::msg("HMAC algorithm must be sha256 or sha512")),
            };
            Value::String(digest)
        }
        OperatorId::HashBucket => {
            let value = object.get("value").ok_or(ExprError::OperatorField {
                operator,
                field: "value".into(),
                issue: "is required",
            })?;
            let salt =
                object
                    .get("salt")
                    .and_then(Value::as_str)
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "salt".into(),
                        issue: "must be a string",
                    })?;
            let buckets = object
                .get("buckets")
                .and_then(Value::as_u64)
                .filter(|value| *value > 0 && *value <= u64::from(u32::MAX))
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "buckets".into(),
                    issue: "must be an integer from 1 to 4294967295",
                })?;
            Value::Number(Number::from(hash_bucket(
                value, salt, buckets, operator, budget,
            )?))
        }
        OperatorId::WeightedPick => {
            let value = object.get("value").filter(|value| !value.is_null()).ok_or(
                ExprError::OperatorField {
                    operator,
                    field: "value".into(),
                    issue: "must not be null",
                },
            )?;
            let salt =
                object
                    .get("salt")
                    .and_then(Value::as_str)
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "salt".into(),
                        issue: "must be a string",
                    })?;
            let choices = object
                .get("choices")
                .and_then(Value::as_array)
                .filter(|choices| !choices.is_empty() && choices.len() <= 64)
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "choices".into(),
                    issue: "must contain 1 to 64 [value, weight] pairs",
                })?;
            let total = weighted_pick_weight_total(choices)
                .map_err(|issue| ExprError::OperatorField {
                    operator,
                    field: "choices".into(),
                    issue,
                })?
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "choices".into(),
                    issue: "weights must resolve to non-negative integers",
                })?;
            budget.charge_steps(choices.len())?;
            let mut offset = hash_bucket(value, salt, total, operator, budget)?;
            choices
                .iter()
                .find_map(|choice| {
                    let pair = choice.as_array()?;
                    let weight = pair.get(1)?.as_u64()?;
                    if offset < weight {
                        pair.first().cloned()
                    } else {
                        offset -= weight;
                        None
                    }
                })
                .ok_or_else(|| ExprError::msg("weighted choice could not be resolved"))?
        }
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: operator.into(),
            });
        }
    };
    if result.is_string() {
        budget.ensure_output_size(&result)?;
    }
    Ok(result)
}

fn hash_bucket(
    value: &Value,
    salt: &str,
    buckets: u64,
    operator: &str,
    budget: &mut EvaluationBudget,
) -> Result<u64, ExprError> {
    let canonical = canonical_bytes(value, budget, operator)?;
    let mut hasher = Sha256::new();
    hasher.update((salt.len() as u64).to_be_bytes());
    hasher.update(salt.as_bytes());
    hasher.update(canonical);
    let mut digest: [u8; 32] = hasher.finalize().into();
    let threshold = buckets.wrapping_neg() % buckets;
    (0..4_u32)
        .find_map(|nonce| {
            if nonce > 0 {
                let mut hasher = Sha256::new();
                hasher.update(digest);
                hasher.update(nonce.to_be_bytes());
                digest = hasher.finalize().into();
            }
            let random = u64::from_be_bytes([
                digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6],
                digest[7],
            ]);
            let product = u128::from(random) * u128::from(buckets);
            let low = product as u64;
            (low >= threshold).then_some((product >> 64) as u64)
        })
        .ok_or_else(|| ExprError::msg("unable to reduce hash to a bucket"))
}

pub(super) fn handles_encoding_fixed(id: OperatorId) -> bool {
    matches!(
        id,
        OperatorId::Blake3
            | OperatorId::HexDecode
            | OperatorId::HexEncode
            | OperatorId::JsonParse
            | OperatorId::JsonStringify
            | OperatorId::Sha3_256
            | OperatorId::Sha512
            | OperatorId::UrlDecode
            | OperatorId::UrlDecodePath
            | OperatorId::UrlEncode
            | OperatorId::UrlEncodePath
    )
}

pub(super) fn evaluate_encoding_fixed(
    id: OperatorId,
    arguments: &[Cow<'_, Value>],
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let argument = arguments.first().ok_or(ExprError::OperatorArity {
        operator: id.name(),
        expected: "one argument",
    })?;
    let value = argument.as_ref();
    match id {
        OperatorId::HexEncode => {
            let bytes = value_bytes(value, id.name())?;
            budget.charge_steps(bytes.len())?;
            let output_bytes = bytes
                .len()
                .checked_mul(2)
                .and_then(|value| value.checked_add(2))
                .ok_or(ExprError::OutputSizeOverflow)?;
            budget.ensure_output_bytes(output_bytes)?;
            Ok(Value::String(hex::encode(bytes.as_ref())))
        }
        OperatorId::HexDecode => {
            let text = value
                .as_str()
                .ok_or_else(|| ExprError::msg("$hexDecode expects text"))?;
            if text.len() > MAX_ARRAY_ITEMS.saturating_mul(2) {
                return Err(ExprError::msg("$hexDecode input exceeds its byte limit"));
            }
            budget.charge_steps(text.len())?;
            let bytes =
                hex::decode(text).map_err(|_| ExprError::msg("invalid hexadecimal input"))?;
            byte_array(&bytes, budget)
        }
        OperatorId::JsonParse => {
            let text = value
                .as_str()
                .ok_or_else(|| ExprError::msg("$jsonParse expects text"))?;
            if text.len() > MAX_JSON_BYTES || !json_depth_within_limit(text) {
                return Err(ExprError::msg("JSON input exceeds its size or depth limit"));
            }
            budget.ensure_output_bytes(text.len())?;
            budget.charge_steps(text.len())?;
            let parsed =
                serde_json::from_str(text).map_err(|_| ExprError::msg("invalid JSON input"))?;
            validate_json_bounds(&parsed, 0, "$jsonParse")?;
            budget.ensure_output_size(&parsed)?;
            Ok(parsed)
        }
        OperatorId::JsonStringify => {
            validate_json_bounds(value, 0, "$jsonStringify")?;
            budget.ensure_output_size(value)?;
            budget.charge_steps(EvaluationBudget::serialized_size(value)?)?;
            budget.ensure_output_bytes(json_string_output_size(value)?)?;
            let canonical = JsonValue::canonicalize_json(value);
            let encoded = serde_json::to_string(&canonical)
                .map_err(|_| ExprError::msg("canonical JSON serialization failed"))?;
            Ok(Value::String(encoded))
        }
        OperatorId::UrlEncode | OperatorId::UrlEncodePath => {
            let text = value
                .as_str()
                .ok_or_else(|| ExprError::msg("URL encoding expects text"))?;
            percent_encode(text, id == OperatorId::UrlEncodePath, budget)
        }
        OperatorId::UrlDecode | OperatorId::UrlDecodePath => {
            let text = value
                .as_str()
                .ok_or_else(|| ExprError::msg("URL decoding expects text"))?;
            percent_decode(text, id == OperatorId::UrlDecodePath, budget)
        }
        OperatorId::Sha512 | OperatorId::Sha3_256 | OperatorId::Blake3 => {
            budget.ensure_output_bytes(if id == OperatorId::Sha512 { 130 } else { 66 })?;
            let canonical = canonical_bytes(value, budget, id.name())?;
            let digest = match id {
                OperatorId::Sha512 => hex::encode(Sha512::digest(&canonical)),
                OperatorId::Sha3_256 => hex::encode(Sha3_256::digest(&canonical)),
                OperatorId::Blake3 => hex::encode(blake3::hash(&canonical).as_bytes()),
                _ => {
                    return Err(ExprError::UnknownOperator {
                        operator: id.name().into(),
                    });
                }
            };
            budget.ensure_output_string_parts([digest.as_str()])?;
            Ok(Value::String(digest))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().into(),
        }),
    }
}

pub(super) fn evaluate_uuid(environment: &Env<'_>) -> Result<Value, ExprError> {
    let execution = &environment.execution;
    let node_id = execution
        .metadata
        .get("nodeId")
        .and_then(Value::as_str)
        .unwrap_or(execution.invocation_id.as_str());
    let mut digest = Sha256::new();
    for component in [
        execution.execution.execution_id.as_str(),
        execution.execution.run_id.as_str(),
        node_id,
        execution.invocation_id.as_str(),
        execution.workflow_id.as_str(),
        execution.version.as_str(),
        execution.namespace.as_str(),
        execution.environment.as_str(),
    ] {
        digest.update((component.len() as u64).to_be_bytes());
        digest.update(component.as_bytes());
    }
    digest.update(execution.attempt.to_be_bytes());
    let digest = digest.finalize();
    let mut id = [0_u8; 16];
    id.copy_from_slice(&digest[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    let encoded = hex::encode(id);
    Ok(Value::String(format!(
        "{}-{}-{}-{}-{}",
        &encoded[..8],
        &encoded[8..12],
        &encoded[12..16],
        &encoded[16..20],
        &encoded[20..]
    )))
}

pub(super) fn handles_fixed(id: OperatorId) -> bool {
    matches!(
        id,
        OperatorId::IsArray
            | OperatorId::IsBool
            | OperatorId::IsEmpty
            | OperatorId::IsNull
            | OperatorId::IsNumber
            | OperatorId::IsObject
            | OperatorId::IsString
            | OperatorId::TypeOf
            | OperatorId::In
            | OperatorId::Includes
            | OperatorId::IndexOf
            | OperatorId::StartsWith
            | OperatorId::EndsWith
            | OperatorId::Left
            | OperatorId::Right
            | OperatorId::LeftBytes
            | OperatorId::RightBytes
            | OperatorId::Between
            | OperatorId::Add
            | OperatorId::Sub
            | OperatorId::Mul
            | OperatorId::Mod
            | OperatorId::Neg
            | OperatorId::Abs
            | OperatorId::Sign
            | OperatorId::Min2
            | OperatorId::Max2
            | OperatorId::Clamp
            | OperatorId::Trim
            | OperatorId::TrimStart
            | OperatorId::TrimEnd
            | OperatorId::First
            | OperatorId::Last
            | OperatorId::Reverse
            | OperatorId::Nth
            | OperatorId::Keys
            | OperatorId::Values
            | OperatorId::Entries
            | OperatorId::FromEntries
            | OperatorId::Blake3
            | OperatorId::HexDecode
            | OperatorId::HexEncode
            | OperatorId::JsonParse
            | OperatorId::JsonStringify
            | OperatorId::Sha3_256
            | OperatorId::Sha512
            | OperatorId::UrlDecode
            | OperatorId::UrlDecodePath
            | OperatorId::UrlEncode
            | OperatorId::UrlEncodePath
    )
}

pub(super) fn evaluate_fixed_resolved(
    id: OperatorId,
    arguments: &[BorrowCow<'_, Value>],
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    if handles_encoding_fixed(id) {
        return evaluate_encoding_fixed(id, arguments, budget);
    }
    Ok(match id {
        OperatorId::IsArray => Value::Bool(arguments[0].as_array().is_some()),
        OperatorId::IsBool => Value::Bool(arguments[0].as_bool().is_some()),
        OperatorId::IsEmpty => Value::Bool(match arguments[0].as_ref() {
            Value::String(value) => value.is_empty(),
            Value::Array(value) => value.is_empty(),
            Value::Object(value) => value.is_empty(),
            _ => false,
        }),
        OperatorId::IsNull => Value::Bool(arguments[0].is_null()),
        OperatorId::IsNumber => Value::Bool(arguments[0].is_number()),
        OperatorId::IsObject => Value::Bool(arguments[0].is_object()),
        OperatorId::IsString => Value::Bool(arguments[0].is_string()),
        OperatorId::TypeOf => Value::String(
            match arguments[0].as_ref() {
                Value::Null => "null",
                Value::Bool(_) => "boolean",
                Value::Number(_) => "number",
                Value::String(_) => "string",
                Value::Array(_) => "array",
                Value::Object(_) => "object",
            }
            .to_owned(),
        ),
        OperatorId::First
        | OperatorId::Last
        | OperatorId::Reverse
        | OperatorId::Nth
        | OperatorId::Keys
        | OperatorId::Values
        | OperatorId::Entries
        | OperatorId::FromEntries
        | OperatorId::Includes
        | OperatorId::In
        | OperatorId::IndexOf => return evaluate_fixed_collection(id, arguments, budget),
        OperatorId::StartsWith
        | OperatorId::EndsWith
        | OperatorId::Left
        | OperatorId::Right
        | OperatorId::LeftBytes
        | OperatorId::RightBytes
        | OperatorId::Between
        | OperatorId::Trim
        | OperatorId::TrimStart
        | OperatorId::TrimEnd => return evaluate_fixed_text(id, arguments, budget),
        OperatorId::Add
        | OperatorId::Sub
        | OperatorId::Mul
        | OperatorId::Mod
        | OperatorId::Neg
        | OperatorId::Abs
        | OperatorId::Sign
        | OperatorId::Min2
        | OperatorId::Max2
        | OperatorId::Clamp => return evaluate_fixed_numeric(id, arguments),
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: id.name().into(),
            });
        }
    })
}

fn evaluate_fixed_collection(
    id: OperatorId,
    arguments: &[BorrowCow<'_, Value>],
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    Ok(match id {
        OperatorId::First | OperatorId::Last | OperatorId::Reverse => {
            let source = arguments[0].as_array().ok_or(ExprError::NotACollection {
                operator: id.name().into(),
            })?;
            if source.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: id.name().into(),
                    items: source.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            match id {
                OperatorId::First => {
                    budget.charge_steps(1)?;
                    match source.first() {
                        Some(value) => {
                            budget.ensure_output_size(value)?;
                            value.clone()
                        }
                        None => Value::Null,
                    }
                }
                OperatorId::Last => {
                    budget.charge_steps(1)?;
                    match source.last() {
                        Some(value) => {
                            budget.ensure_output_size(value)?;
                            value.clone()
                        }
                        None => Value::Null,
                    }
                }
                OperatorId::Reverse => {
                    budget.charge_steps(source.len())?;
                    budget.ensure_output_array(source.iter())?;
                    Value::Array(source.iter().rev().cloned().collect())
                }
                _ => {
                    return Err(ExprError::UnknownOperator {
                        operator: id.name().into(),
                    });
                }
            }
        }
        OperatorId::Nth => {
            let source = arguments[0].as_array().ok_or(ExprError::NotACollection {
                operator: id.name().into(),
            })?;
            if source.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: id.name().into(),
                    items: source.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            let index = arguments[1]
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| ExprError::msg("$nth index must be a nonnegative integer"))?;
            budget.charge_steps(1)?;
            match source.get(index) {
                Some(value) => {
                    budget.ensure_output_size(value)?;
                    value.clone()
                }
                None => Value::Null,
            }
        }
        OperatorId::Keys | OperatorId::Values | OperatorId::Entries => {
            let source = arguments[0]
                .as_object()
                .ok_or_else(|| ExprError::msg(format!("{} expects an object", id.name())))?;
            if source.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: id.name().into(),
                    items: source.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            budget.charge_steps(source.len())?;
            match id {
                OperatorId::Keys => {
                    let mut bytes = 2usize;
                    for (index, (key, _)) in source.iter().enumerate() {
                        budget.ensure_output_array_string_append(&mut bytes, index == 0, key)?;
                    }
                    Value::Array(source.keys().cloned().map(Value::String).collect())
                }
                OperatorId::Values => {
                    budget.ensure_output_array(source.values())?;
                    Value::Array(source.values().cloned().collect())
                }
                OperatorId::Entries => {
                    let mut bytes = 2usize;
                    for (index, (key, value)) in source.iter().enumerate() {
                        budget.ensure_output_array_pair_append(
                            &mut bytes,
                            index == 0,
                            key,
                            value,
                        )?;
                    }
                    let mut entries = Vec::with_capacity(source.len());
                    entries.extend(source.iter().map(|(key, value)| {
                        Value::Array(vec![Value::String(key.clone()), value.clone()])
                    }));
                    Value::Array(entries)
                }
                _ => {
                    return Err(ExprError::UnknownOperator {
                        operator: id.name().into(),
                    });
                }
            }
        }
        OperatorId::FromEntries => {
            let source = arguments[0].as_array().ok_or(ExprError::NotACollection {
                operator: id.name().into(),
            })?;
            if source.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: id.name().into(),
                    items: source.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            budget.ensure_output_size(arguments[0].as_ref())?;
            budget.charge_steps(source.len())?;
            let mut output = Map::new();
            for entry in source {
                let pair = entry
                    .as_array()
                    .filter(|pair| pair.len() == 2)
                    .ok_or_else(|| {
                        ExprError::msg("$fromEntries entries must be two-item arrays")
                    })?;
                let key = pair[0]
                    .as_str()
                    .ok_or_else(|| ExprError::msg("$fromEntries keys must be strings"))?;
                output.insert(key.to_owned(), pair[1].clone());
            }
            Value::Object(output)
        }
        OperatorId::Includes => {
            let Some(haystack) = arguments[0].as_array() else {
                return Err(ExprError::msg(
                    "$includes requires an array as its first argument",
                ));
            };
            if haystack.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: "$includes".into(),
                    items: haystack.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            let mut found = false;
            for candidate in haystack {
                budget.charge_steps(1)?;
                if JsonValue::canonical_eq(candidate, arguments[1].as_ref()) {
                    found = true;
                    break;
                }
            }
            Value::Bool(found)
        }
        OperatorId::In => {
            let Some(haystack) = arguments[1].as_array() else {
                return Err(ExprError::msg(
                    "$in requires an array as its second argument",
                ));
            };
            if haystack.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: "$in".into(),
                    items: haystack.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            let mut found = false;
            for candidate in haystack {
                budget.charge_steps(1)?;
                if JsonValue::canonical_eq(candidate, arguments[0].as_ref()) {
                    found = true;
                    break;
                }
            }
            Value::Bool(found)
        }
        OperatorId::IndexOf => {
            let index = match (arguments[0].as_ref(), arguments[1].as_ref()) {
                (Value::String(source), Value::String(search)) => {
                    budget.charge_steps(source.len())?;
                    source
                        .find(search)
                        .map(|byte_index| source[..byte_index].chars().count())
                }
                (Value::Array(source), search) => {
                    if source.len() > MAX_ARRAY_ITEMS {
                        return Err(ExprError::CollectionTooLarge {
                            operator: "$indexOf".into(),
                            items: source.len(),
                            limit: MAX_ARRAY_ITEMS,
                        });
                    }
                    let mut found = None;
                    for (index, candidate) in source.iter().enumerate() {
                        budget.charge_steps(1)?;
                        if JsonValue::canonical_eq(candidate, search) {
                            found = Some(index);
                            break;
                        }
                    }
                    found
                }
                _ => return Err(ExprError::msg("$indexOf expects a string or array")),
            };
            Value::Number(Number::from(index.map_or(-1_i64, |index| index as i64)))
        }
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: id.name().into(),
            });
        }
    })
}

fn evaluate_fixed_text(
    id: OperatorId,
    arguments: &[BorrowCow<'_, Value>],
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    Ok(match id {
        OperatorId::StartsWith | OperatorId::EndsWith => {
            let source = arguments[0]
                .as_str()
                .ok_or_else(|| ExprError::msg("text argument must be a string"))?;
            let search = arguments[1]
                .as_str()
                .ok_or_else(|| ExprError::msg("text search must be a string"))?;
            Value::Bool(if id == OperatorId::StartsWith {
                budget.charge_steps(search.len())?;
                source.starts_with(search)
            } else {
                budget.charge_steps(search.len())?;
                source.ends_with(search)
            })
        }
        OperatorId::Left | OperatorId::Right | OperatorId::LeftBytes | OperatorId::RightBytes => {
            let source = arguments[0]
                .as_str()
                .ok_or_else(|| ExprError::msg("text argument must be a string"))?;
            let count = text_count(arguments[1].as_ref(), id.name())?;
            budget.charge_steps(source.len())?;
            let slice = if matches!(id, OperatorId::Left | OperatorId::Right) {
                let char_count = source.chars().count();
                let count = count.min(char_count);
                let boundary = if id == OperatorId::Left {
                    source
                        .char_indices()
                        .nth(count)
                        .map_or(source.len(), |(index, _)| index)
                } else {
                    source
                        .char_indices()
                        .nth(char_count - count)
                        .map_or(source.len(), |(index, _)| index)
                };
                if id == OperatorId::Left {
                    &source[..boundary]
                } else {
                    &source[boundary..]
                }
            } else {
                let count = count.min(source.len());
                let boundary = if id == OperatorId::LeftBytes {
                    count
                } else {
                    source.len() - count
                };
                if !source.is_char_boundary(boundary) {
                    return Err(ExprError::msg(
                        "byte index is not a UTF-8 character boundary",
                    ));
                }
                if id == OperatorId::LeftBytes {
                    &source[..boundary]
                } else {
                    &source[boundary..]
                }
            };
            budget.ensure_output_string_parts([slice])?;
            Value::String(slice.into())
        }
        OperatorId::Between => {
            let value = arguments[0].as_ref();
            let lower = arguments[1].as_ref();
            let upper = arguments[2].as_ref();
            let lower_cmp = AggregateEvaluator::compare_json(value, lower);
            let upper_cmp = AggregateEvaluator::compare_json(value, upper);
            Value::Bool(!lower_cmp.is_lt() && !upper_cmp.is_gt())
        }
        OperatorId::Trim | OperatorId::TrimStart | OperatorId::TrimEnd => {
            let source = arguments[0]
                .as_str()
                .ok_or_else(|| ExprError::msg("text argument must be a string"))?;
            budget.charge_steps(source.len())?;
            let trimmed = match id {
                OperatorId::Trim => source.trim(),
                OperatorId::TrimStart => source.trim_start(),
                OperatorId::TrimEnd => source.trim_end(),
                _ => source,
            };
            budget.ensure_output_string_parts([trimmed])?;
            Value::String(trimmed.to_owned())
        }
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: id.name().into(),
            });
        }
    })
}

fn evaluate_fixed_numeric(
    id: OperatorId,
    arguments: &[BorrowCow<'_, Value>],
) -> Result<Value, ExprError> {
    Ok(match id {
        OperatorId::Add
        | OperatorId::Sub
        | OperatorId::Mul
        | OperatorId::Mod
        | OperatorId::Neg
        | OperatorId::Abs
        | OperatorId::Sign
        | OperatorId::Min2
        | OperatorId::Max2
        | OperatorId::Clamp => {
            let mut values: [Numeric; 3] = ArrayFromFn(|_| Numeric::Integer(0));
            for (index, value) in arguments.iter().enumerate() {
                values[index] = Numeric::parse(index, value.as_ref())?;
            }
            if id == OperatorId::Mod && values[1].compare(&Numeric::Integer(0)).is_eq() {
                return Err(ExprError::msg("$mod divisor must be nonzero"));
            }
            let result = match id {
                OperatorId::Add => values[0].clone().checked_add(values[1].clone())?,
                OperatorId::Sub => values[0].clone().checked_sub(&values[1].clone())?,
                OperatorId::Mul => values[0].clone().checked_mul(&values[1].clone())?,
                OperatorId::Mod => values[0].clone().checked_rem(&values[1].clone())?,
                OperatorId::Neg => values[0].clone().checked_neg()?,
                OperatorId::Abs => values[0].clone().checked_abs()?,
                OperatorId::Sign => {
                    let sign = values[0].compare(&Numeric::Integer(0));
                    Numeric::Integer(match sign {
                        Ordering::Less => -1,
                        Ordering::Equal => 0,
                        Ordering::Greater => 1,
                    })
                }
                OperatorId::Min2 => {
                    if values[0].compare(&values[1]).is_gt() {
                        values[1].clone()
                    } else {
                        values[0].clone()
                    }
                }
                OperatorId::Max2 => {
                    if values[0].compare(&values[1]).is_lt() {
                        values[1].clone()
                    } else {
                        values[0].clone()
                    }
                }
                OperatorId::Clamp => {
                    if values[1].compare(&values[2]).is_gt() {
                        return Err(ExprError::msg("$clamp lower bound exceeds upper bound"));
                    }
                    if values[0].compare(&values[1]).is_lt() {
                        values[1].clone()
                    } else if values[0].compare(&values[2]).is_gt() {
                        values[2].clone()
                    } else {
                        values[0].clone()
                    }
                }
                _ => {
                    return Err(ExprError::UnknownOperator {
                        operator: id.name().into(),
                    });
                }
            };
            result.exact_json_value()
        }
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: id.name().into(),
            });
        }
    })
}
