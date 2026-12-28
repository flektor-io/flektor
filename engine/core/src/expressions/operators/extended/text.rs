use regex::{Regex, RegexBuilder};
use serde_json::Value;
use std::iter::repeat_n as IterRepeatN;
use unicode_normalization::UnicodeNormalization;
use unicode_normalization::char::is_combining_mark;
use unicode_segmentation::UnicodeSegmentation;

use crate::{EvaluationBudget, ExprError, OperatorId};

const MAX_REGEX_PATTERN_BYTES: usize = 4 * 1024;
const MAX_TEXT_BYTES: usize = 1024 * 1024;

pub(super) fn evaluate(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::LengthBytes
        | OperatorId::LengthGraphemes
        | OperatorId::Capitalize
        | OperatorId::Slugify => evaluate_unary(id, unary_value(raw)?, budget),
        OperatorId::PadStart
        | OperatorId::PadEnd
        | OperatorId::Repeat
        | OperatorId::Normalize
        | OperatorId::Mask
        | OperatorId::Truncate => text_object(id, raw, budget),
        OperatorId::RegexMatchAll | OperatorId::RegexReplace | OperatorId::RegexSplit => {
            regex_operator(id, raw, budget)
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_unary(
    id: OperatorId,
    value: &Value,
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    let text = value
        .as_str()
        .ok_or_else(|| ExprError::msg("text operator requires a string"))?;
    if text.len() > MAX_TEXT_BYTES {
        return Err(ExprError::msg("text input exceeds the operator limit"));
    }
    let result = match id {
        OperatorId::LengthBytes => return Ok(Value::from(text.len() as u64)),
        OperatorId::LengthGraphemes => {
            return Ok(Value::from(text.graphemes(true).count() as u64));
        }
        OperatorId::Capitalize => {
            let mut characters = text.chars();
            let Some(first) = characters.next() else {
                return Ok(Value::String(String::new()));
            };
            let mut output = first.to_uppercase().collect::<String>();
            output.extend(characters.flat_map(char::to_lowercase));
            output
        }
        OperatorId::Slugify => slugify(text),
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: id.name().into(),
            });
        }
    };
    budget.ensure_output_bytes(result.len())?;
    Ok(Value::String(result))
}

fn text_object(id: OperatorId, raw: &Value, budget: &EvaluationBudget) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("text operator requires an object"))?;
    let text = object
        .get("value")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("text operator value must be text"))?;
    if text.len() > MAX_TEXT_BYTES {
        return Err(ExprError::msg("text input exceeds the operator limit"));
    }
    match id {
        OperatorId::PadStart | OperatorId::PadEnd => {
            let target = count(object.get("length"), 1_000_000, "$pad length")?;
            let pad = object.get("with").and_then(Value::as_str).unwrap_or(" ");
            if pad.len() > MAX_TEXT_BYTES {
                return Err(ExprError::msg("padding text exceeds the operator limit"));
            }
            let current = text.chars().count();
            if current >= target {
                return Ok(Value::String(text.to_string()));
            }
            if pad.is_empty() {
                return Err(ExprError::msg("padding text must not be empty"));
            }
            let needed = target - current;
            let pad_bytes = repeated_chars_bytes(pad, needed);
            budget.ensure_output_bytes(
                text.len()
                    .checked_add(pad_bytes)
                    .ok_or(ExprError::OutputSizeOverflow)?,
            )?;
            let mut output = String::with_capacity(text.len() + pad_bytes);
            if id == OperatorId::PadStart {
                output.extend(pad.chars().cycle().take(needed));
                output.push_str(text);
            } else {
                output.push_str(text);
                output.extend(pad.chars().cycle().take(needed));
            }
            Ok(Value::String(output))
        }
        OperatorId::Repeat => {
            let copies = count(object.get("count"), 1_000_000, "$repeat count")?;
            let bytes = text
                .len()
                .checked_mul(copies)
                .ok_or(ExprError::OutputSizeOverflow)?;
            budget.ensure_output_bytes(bytes)?;
            Ok(Value::String(text.repeat(copies)))
        }
        OperatorId::Normalize => {
            let form = object.get("form").and_then(Value::as_str).unwrap_or("NFC");
            let output = match form {
                "NFC" => text.nfc().collect::<String>(),
                "NFKC" => text.nfkc().collect::<String>(),
                _ => return Err(ExprError::msg("$normalize form must be NFC or NFKC")),
            };
            budget.ensure_output_bytes(output.len())?;
            Ok(Value::String(output))
        }
        OperatorId::Mask => {
            let visible = count(object.get("visible"), 1_000_000, "$mask visible")?;
            let mask = object
                .get("character")
                .and_then(Value::as_str)
                .unwrap_or("*");
            if mask.len() > MAX_TEXT_BYTES {
                return Err(ExprError::msg("mask text exceeds the operator limit"));
            }
            if mask.chars().count() != 1 {
                return Err(ExprError::msg("$mask character must be one Unicode scalar"));
            }
            let chars: Vec<char> = text.chars().collect();
            let hidden = chars.len().saturating_sub(visible);
            let output_bytes = hidden
                .checked_mul(mask.len())
                .and_then(|bytes| {
                    bytes.checked_add(
                        chars
                            .iter()
                            .skip(hidden)
                            .map(|ch| ch.len_utf8())
                            .sum::<usize>(),
                    )
                })
                .ok_or(ExprError::OutputSizeOverflow)?;
            budget.ensure_output_bytes(output_bytes)?;
            let mut output = String::with_capacity(output_bytes);
            output.extend(IterRepeatN(mask.chars().next().unwrap_or('*'), hidden));
            output.extend(chars.into_iter().skip(hidden));
            Ok(Value::String(output))
        }
        OperatorId::Truncate => {
            let target = count(object.get("length"), 1_000_000, "$truncate length")?;
            let suffix = object.get("suffix").and_then(Value::as_str).unwrap_or("…");
            if suffix.len() > MAX_TEXT_BYTES {
                return Err(ExprError::msg("truncate suffix exceeds the operator limit"));
            }
            if text.chars().count() <= target {
                return Ok(Value::String(text.to_string()));
            }
            let suffix_chars = suffix.chars().count().min(target);
            let prefix_chars = target.saturating_sub(suffix_chars);
            let mut output = text.chars().take(prefix_chars).collect::<String>();
            output.extend(suffix.chars().take(suffix_chars));
            budget.ensure_output_bytes(output.len())?;
            Ok(Value::String(output))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().into(),
        }),
    }
}

fn regex_operator(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("regex operator requires an object"))?;
    let text = object
        .get("value")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("regex operator value must be text"))?;
    let pattern = object
        .get("pattern")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("regex pattern must be text"))?;
    if text.len() > MAX_TEXT_BYTES || pattern.len() > MAX_REGEX_PATTERN_BYTES {
        return Err(ExprError::msg("regex input exceeds the operator limit"));
    }
    let regex = compile_regex(pattern, object.get("flags").and_then(Value::as_str))?;
    match id {
        OperatorId::RegexMatchAll => {
            let mut output = Vec::new();
            let mut bytes = 2usize;
            for matched in regex.find_iter(text) {
                if output.len() == 10_000 {
                    return Err(ExprError::CollectionTooLarge {
                        operator: id.name().into(),
                        items: output.len() + 1,
                        limit: 10_000,
                    });
                }
                let text = matched.as_str();
                budget.ensure_output_array_string_append(&mut bytes, output.is_empty(), text)?;
                output.push(Value::String(text.into()));
            }
            Ok(Value::Array(output))
        }
        OperatorId::RegexReplace => {
            let replacement = object
                .get("replacement")
                .and_then(Value::as_str)
                .ok_or_else(|| ExprError::msg("$regexReplace replacement must be text"))?;
            if replacement.len() > MAX_TEXT_BYTES {
                return Err(ExprError::msg(
                    "regex replacement exceeds the operator limit",
                ));
            }
            let mut output = String::new();
            let mut cursor = 0usize;
            for captures in regex.captures_iter(text) {
                let matched = captures
                    .get(0)
                    .ok_or_else(|| ExprError::msg("regex match has no whole-match group"))?;
                append_checked(&mut output, &text[cursor..matched.start()], budget)?;
                let mut expanded = String::new();
                captures.expand(replacement, &mut expanded);
                append_checked(&mut output, &expanded, budget)?;
                cursor = matched.end();
            }
            append_checked(&mut output, &text[cursor..], budget)?;
            Ok(Value::String(output))
        }
        OperatorId::RegexSplit => {
            let limit = object
                .get("limit")
                .map(|value| count(Some(value), 10_000, "$regexSplit limit"))
                .transpose()?
                .unwrap_or(10_000);
            let values = regex.splitn(text, limit).collect::<Vec<_>>();
            if values.len() > 10_000 {
                return Err(ExprError::CollectionTooLarge {
                    operator: id.name().into(),
                    items: values.len(),
                    limit: 10_000,
                });
            }
            let mut output = Vec::with_capacity(values.len());
            let mut bytes = 2usize;
            for value in values {
                budget.ensure_output_array_string_append(&mut bytes, output.is_empty(), value)?;
                output.push(Value::String(value.to_string()));
            }
            Ok(Value::Array(output))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().into(),
        }),
    }
}

fn compile_regex(pattern: &str, flags: Option<&str>) -> Result<Regex, ExprError> {
    let mut builder = RegexBuilder::new(pattern);
    if let Some(flags) = flags {
        for flag in flags.chars() {
            match flag {
                'i' => builder.case_insensitive(true),
                'm' => builder.multi_line(true),
                's' => builder.dot_matches_new_line(true),
                _ => return Err(ExprError::msg("regex flags may contain only i, m, and s")),
            };
        }
    }
    builder
        .size_limit(4 * 1024 * 1024)
        .build()
        .map_err(|_| ExprError::msg("regex pattern is invalid"))
}

fn append_checked(
    output: &mut String,
    addition: &str,
    budget: &EvaluationBudget,
) -> Result<(), ExprError> {
    let length = output
        .len()
        .checked_add(addition.len())
        .ok_or(ExprError::OutputSizeOverflow)?;
    budget.ensure_output_bytes(length)?;
    output.push_str(addition);
    Ok(())
}

fn slugify(text: &str) -> String {
    let mut output = String::new();
    let mut separator = false;
    for character in text.nfkd().flat_map(char::to_lowercase) {
        if is_combining_mark(character) {
            continue;
        }
        if character.is_ascii_alphanumeric() {
            if separator && !output.is_empty() {
                output.push('-');
            }
            separator = false;
            output.push(character);
        } else {
            separator = true;
        }
    }
    output
}

fn repeated_chars_bytes(pad: &str, count: usize) -> usize {
    let characters: Vec<char> = pad.chars().collect();
    let full = count / characters.len();
    let remainder = count % characters.len();
    full * pad.len()
        + characters
            .iter()
            .take(remainder)
            .map(|value| value.len_utf8())
            .sum::<usize>()
}

fn count(value: Option<&Value>, maximum: usize, label: &str) -> Result<usize, ExprError> {
    value
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .filter(|value| *value <= maximum)
        .ok_or_else(|| {
            ExprError::msg(format!(
                "{label} must be an integer no greater than {maximum}"
            ))
        })
}

fn unary_value(raw: &Value) -> Result<&Value, ExprError> {
    match raw {
        Value::Array(values) if values.len() == 1 => Ok(&values[0]),
        _ => Err(ExprError::msg("operator requires one argument")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{evaluate_unary, regex_operator, text_object};
    use crate::{EvaluationBudget, EvaluationLimits, OperatorId};

    fn budget() -> EvaluationBudget {
        EvaluationBudget::new(EvaluationLimits::default()).expect("budget")
    }

    #[test]
    fn text_operators_use_pinned_scalar_and_grapheme_behavior() {
        assert_eq!(
            evaluate_unary(OperatorId::LengthBytes, &json!("é"), &budget()).expect("bytes"),
            json!(2)
        );
        assert_eq!(
            evaluate_unary(OperatorId::LengthGraphemes, &json!("🇦🇷"), &budget())
                .expect("graphemes"),
            json!(1)
        );
        assert_eq!(
            evaluate_unary(OperatorId::Slugify, &json!("Crème brûlée"), &budget()).expect("slug"),
            json!("creme-brulee")
        );
        assert_eq!(
            text_object(
                OperatorId::PadStart,
                &json!({"value":"a","length":3,"with":"xy"}),
                &budget()
            )
            .expect("pad"),
            json!("xya")
        );
    }

    #[test]
    fn regex_replacement_expands_capture_groups() {
        let result = regex_operator(
            OperatorId::RegexReplace,
            &json!({"value":"a1b2","pattern":"([0-9])","replacement":"x$1"}),
            &mut budget(),
        )
        .expect("replacement");
        assert_eq!(result, json!("ax1bx2"));
    }

    #[test]
    fn regex_split_limit_caps_the_number_of_fields() {
        let result = regex_operator(
            OperatorId::RegexSplit,
            &json!({"value":"a,b,c","pattern":",","limit":2}),
            &mut budget(),
        )
        .expect("split");
        assert_eq!(result, json!(["a", "b,c"]));
    }
}
