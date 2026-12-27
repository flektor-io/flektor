use std::borrow::Cow;

use serde_json::Value;

use crate::{EvaluationBudget, ExprError, JsonValue};

#[derive(Clone, Debug)]
pub(crate) enum TemplatePart {
    Literal(String),
    Placeholder(String),
}

pub(crate) fn compile_template(template: &str) -> Result<Vec<TemplatePart>, ExprError> {
    if template.len() > 64 * 1024 {
        return Err(ExprError::msg("$template source exceeds 64 KiB"));
    }
    let mut parts = Vec::new();
    let mut cursor = 0usize;
    while let Some(start) = template[cursor..].find("{{") {
        let start = cursor + start;
        if let Some(end_before) = template[cursor..start].find("}}") {
            let _ = end_before;
            return Err(ExprError::msg(
                "$template has an unmatched closing delimiter",
            ));
        }
        if start > cursor {
            parts.push(TemplatePart::Literal(template[cursor..start].to_string()));
        }
        let body_start = start + 2;
        let Some(relative_end) = template[body_start..].find("}}") else {
            return Err(ExprError::msg(
                "$template has an unmatched opening delimiter",
            ));
        };
        let end = body_start + relative_end;
        let path = template[body_start..end].trim();
        if path.is_empty()
            || path.split('.').any(|segment| segment.is_empty())
            || path.contains(['{', '}'])
        {
            return Err(ExprError::msg("$template placeholder path is invalid"));
        }
        parts.push(TemplatePart::Placeholder(path.to_string()));
        cursor = end + 2;
    }
    if template[cursor..].contains("}}") {
        return Err(ExprError::msg(
            "$template has an unmatched closing delimiter",
        ));
    }
    if cursor < template.len() {
        parts.push(TemplatePart::Literal(template[cursor..].to_string()));
    }
    Ok(parts)
}

pub(crate) fn evaluate_resolved(
    raw: &Value,
    compiled: Option<&[TemplatePart]>,
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$template requires an object"))?;
    let template = object
        .get("template")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("$template template must be text"))?;
    let values = object
        .get("values")
        .and_then(Value::as_object)
        .ok_or_else(|| ExprError::msg("$template values must be an object"))?;
    let escape = object
        .get("escape")
        .and_then(Value::as_str)
        .unwrap_or("none");
    if !matches!(escape, "none" | "json" | "url") {
        return Err(ExprError::msg(
            "$template escape must be none, json, or url",
        ));
    }
    let defaults = object.get("defaults").and_then(Value::as_object);
    let parts;
    let parts = match compiled {
        Some(parts) => parts,
        None => {
            parts = compile_template(template)?;
            &parts
        }
    };
    let mut output = String::new();
    for part in parts {
        let addition = match part {
            TemplatePart::Literal(value) => {
                budget.ensure_output_bytes(
                    output
                        .len()
                        .checked_add(value.len())
                        .ok_or(ExprError::OutputSizeOverflow)?,
                )?;
                value.clone()
            }
            TemplatePart::Placeholder(path) => {
                let value = lookup(values, path)
                    .or_else(|| defaults.and_then(|defaults| defaults.get(path)))
                    .ok_or_else(|| ExprError::msg("$template placeholder value is missing"))?;
                let serialized;
                let text = match value {
                    Value::String(text) => Cow::Borrowed(text.as_str()),
                    other => {
                        budget.ensure_output_size(other)?;
                        serialized = serde_json::to_string(&JsonValue::canonicalize_json(other))
                            .map_err(|_| ExprError::msg("$template value serialization failed"))?;
                        Cow::Owned(serialized)
                    }
                };
                let escaped_bytes = match escape {
                    "none" => text.len(),
                    "json" => json_escaped_length(&text)?,
                    "url" => url_escaped_length(&text)?,
                    _ => unreachable!(),
                };
                budget.ensure_output_bytes(
                    output
                        .len()
                        .checked_add(escaped_bytes)
                        .ok_or(ExprError::OutputSizeOverflow)?,
                )?;
                match escape {
                    "none" => text.into_owned(),
                    "json" => json_escape_content(&text)?,
                    "url" => url_escape(&text),
                    _ => unreachable!(),
                }
            }
        };
        let next = output
            .len()
            .checked_add(addition.len())
            .ok_or(ExprError::OutputSizeOverflow)?;
        budget.ensure_output_bytes(next)?;
        output.push_str(&addition);
    }
    Ok(Value::String(output))
}

fn json_escaped_length(text: &str) -> Result<usize, ExprError> {
    text.chars().try_fold(0usize, |length, character| {
        let escaped = match character {
            '"' | '\\' | '\u{0008}' | '\u{000c}' | '\n' | '\r' | '\t' => 2,
            '\u{0000}'..='\u{001f}' => 6,
            _ => character.len_utf8(),
        };
        length
            .checked_add(escaped)
            .ok_or(ExprError::OutputSizeOverflow)
    })
}

fn url_escaped_length(text: &str) -> Result<usize, ExprError> {
    text.bytes().try_fold(0usize, |length, byte| {
        length
            .checked_add(
                if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                    1
                } else {
                    3
                },
            )
            .ok_or(ExprError::OutputSizeOverflow)
    })
}

fn lookup<'a>(values: &'a serde_json::Map<String, Value>, path: &str) -> Option<&'a Value> {
    let mut current = values.get(path.split('.').next()?)?;
    for segment in path.split('.').skip(1) {
        current = current.as_object()?.get(segment)?;
    }
    Some(current)
}

fn json_escape_content(value: &str) -> Result<String, ExprError> {
    let encoded = serde_json::to_string(value)
        .map_err(|_| ExprError::msg("$template JSON escaping failed"))?;
    Ok(encoded[1..encoded.len() - 1].to_string())
}

fn url_escape(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            output.push(char::from(byte));
        } else {
            output.push('%');
            output.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            output.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{compile_template, evaluate_resolved};
    use crate::{EvaluationBudget, EvaluationLimits};

    #[test]
    fn template_compiles_paths_and_applies_escape_and_defaults() {
        let parts = compile_template("{{user.name}} {{missing}}").expect("template plan");
        let raw = json!({
            "template":"{{user.name}} {{missing}}",
            "values":{"user":{"name":"Ada & Bob"}},
            "defaults":{"missing":"none"},
            "escape":"url"
        });
        let budget = EvaluationBudget::new(EvaluationLimits::default()).expect("budget");
        assert_eq!(
            evaluate_resolved(&raw, Some(&parts), &budget).expect("render"),
            json!("Ada%20%26%20Bob none")
        );
    }
}
