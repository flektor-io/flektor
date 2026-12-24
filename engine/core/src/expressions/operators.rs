use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use std::array::from_fn as ArrayFromFn;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::iter::once as IterOnce;
use std::slice::from_ref as SliceFromRef;

#[cfg(feature = "decimal")]
use crate::expressions::decimal::evaluate_raw as evaluate_decimal_raw;
use crate::{
    AggregateEvaluator, AtReference, Env, EvaluationBudget, EvaluationLimits, ExprError,
    ExpressionResolver, JsonValue, MathEvaluator, OperatorCatalog, OperatorId, OperatorShape,
    PathSegments,
};
use flektor_contracts::domain::utils::{MAX_ARRAY_ITEMS, MAX_DEPTH};

mod date_time;
mod extended;
mod plan_state;
mod tier1;
pub use date_time::TIME_ZONE_DATABASE_VERSION;
pub(crate) use extended::{
    evaluate_template, mapping_values, partition_values, projected_result, unique_by_pairs,
};
pub(crate) use plan_state::{
    OperatorPlanState, compile_plan_state, evaluate_in_literal, evaluate_regex_with_state,
};
use tier1::RawOperatorInput;

/// Evaluates the built-in workflow expression operators.
pub struct OperatorEvaluator;

pub(crate) fn weighted_pick_weight_total(choices: &[Value]) -> Result<Option<u64>, &'static str> {
    if choices.is_empty() || choices.len() > 64 {
        return Err("choices must contain 1 to 64 [value, weight] pairs");
    }
    let mut total = 0_u64;
    let mut computed_weight = false;
    for choice in choices {
        let Some(pair) = choice.as_array().filter(|pair| pair.len() == 2) else {
            return Err("each entry must be a [value, weight] pair");
        };
        let weight = &pair[1];
        let dynamic = weight.as_str().is_some_and(AtReference::is_at_reference)
            || weight
                .as_object()
                .is_some_and(AtReference::is_expression_object);
        if dynamic {
            computed_weight = true;
            continue;
        }
        let Some(weight) = weight.as_u64() else {
            return Err("weights must be non-negative integers");
        };
        total = total
            .checked_add(weight)
            .filter(|total| *total <= 1_000_000)
            .ok_or("weight sum must be at most 1000000")?;
    }
    if computed_weight {
        return Ok(None);
    }
    if total == 0 {
        return Err("weight sum must be from 1 to 1000000");
    }
    Ok(Some(total))
}

impl OperatorEvaluator {
    const MAX_JOIN_OUTPUT_BYTES: usize = 64 * 1024;

    pub(crate) fn validate_zone_field(
        id: OperatorId,
        field: &str,
        value: &Value,
    ) -> Result<(), ExprError> {
        date_time::validate_zone_field(id, field, value)
    }

    fn object_field<'a>(
        operator: &str,
        object: &'a Map<String, Value>,
        field: &str,
    ) -> Result<&'a Value, ExprError> {
        object
            .get(field)
            .ok_or_else(|| ExprError::msg(format!("{operator} requires \"{field}\"")))
    }

    fn evaluate_join(
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let object = raw.as_object().ok_or_else(|| {
            ExprError::msg("$join requires an object with \"items\" and \"separator\"")
        })?;
        let items = ExpressionResolver::resolve_inner_with_budget(
            Self::object_field("$join", object, "items")?,
            environment,
            depth + 1,
            budget,
        )?;
        let items = items
            .as_array()
            .ok_or_else(|| ExprError::msg("$join items must resolve to an array"))?;
        if items.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$join".into(),
                items: items.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
        let separator = ExpressionResolver::resolve_inner_with_budget(
            Self::object_field("$join", object, "separator")?,
            environment,
            depth + 1,
            budget,
        )?;
        let separator = separator
            .as_str()
            .ok_or_else(|| ExprError::msg("$join separator must be a string"))?;
        let skip_empty = match object.get("skipEmpty") {
            Some(value) => ExpressionResolver::resolve_inner_with_budget(
                value,
                environment,
                depth + 1,
                budget,
            )?
            .as_bool()
            .ok_or_else(|| ExprError::msg("$join skipEmpty must be a boolean"))?,
            None => false,
        };

        if items.iter().any(|item| item.as_str().is_none()) {
            return Err(ExprError::msg("$join items must contain only strings"));
        }
        budget.charge_steps(items.len())?;
        let joined = items
            .iter()
            .filter_map(Value::as_str)
            .filter(|item| !skip_empty || !item.is_empty());
        budget.ensure_output_join(joined, separator)?;
        let output_bytes = items
            .iter()
            .filter_map(Value::as_str)
            .filter(|item| !skip_empty || !item.is_empty())
            .map(str::len)
            .sum::<usize>()
            .saturating_add(
                separator.len().saturating_mul(
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|item| !skip_empty || !item.is_empty())
                        .count()
                        .saturating_sub(1),
                ),
            );
        if output_bytes > Self::MAX_JOIN_OUTPUT_BYTES {
            return Err(ExprError::msg(format!(
                "$join output exceeds the {} byte limit",
                Self::MAX_JOIN_OUTPUT_BYTES
            )));
        }
        let mut output = String::with_capacity(output_bytes);
        let mut emitted = 0usize;
        for item in items.iter().filter_map(Value::as_str) {
            if skip_empty && item.is_empty() {
                continue;
            }
            if emitted > 0 {
                output.push_str(separator);
            }
            output.push_str(item);
            emitted += 1;
            if output.len() > Self::MAX_JOIN_OUTPUT_BYTES {
                return Err(ExprError::msg(format!(
                    "$join output exceeds the {} byte limit",
                    Self::MAX_JOIN_OUTPUT_BYTES
                )));
            }
        }
        Ok(Value::String(output))
    }

    /// Evaluates one operator with the default expression evaluation limits.
    pub fn evaluate_operator(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
    ) -> Result<Value, ExprError> {
        OperatorEvaluator::evaluate_operator_at(operator, raw, environment, 0)
    }

    /// Evaluates one operator with caller-selected expression limits.
    pub fn evaluate_operator_with_limits(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        limits: EvaluationLimits,
    ) -> Result<Value, ExprError> {
        let mut budget = EvaluationBudget::new(limits)?;
        OperatorEvaluator::evaluate_operator_at_with_budget(
            operator,
            raw,
            environment,
            0,
            &mut budget,
        )
    }

    pub(super) fn evaluate_uuid(
        environment: &Env<'_>,
        budget: &EvaluationBudget,
    ) -> Result<Value, ExprError> {
        budget.ensure_output_string_parts(["00000000-0000-8000-8000-000000000000"])?;
        tier1::evaluate_uuid(environment)
    }

    pub(super) fn evaluate_resolved_at(
        id: OperatorId,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if depth > MAX_DEPTH {
            return Err(ExprError::msg(format!(
                "expression nests deeper than the {MAX_DEPTH} level limit"
            )));
        }
        if date_time::handles(id) {
            let value = date_time::evaluate_resolved(id, raw, budget)?;
            budget.charge_output(&value)?;
            return Ok(value);
        }
        if extended::handles(id) {
            let value = extended::evaluate_resolved(id, raw, budget)?;
            budget.charge_output(&value)?;
            return Ok(value);
        }
        let value = match id {
            OperatorId::Join => OperatorEvaluator::evaluate_join_resolved(raw, budget)?,
            OperatorId::Split | OperatorId::Substring | OperatorId::SubstringBytes => {
                tier1::evaluate_text_object(RawOperatorInput::new(id, raw, budget))?
            }
            OperatorId::Take | OperatorId::Drop | OperatorId::Flatten => {
                tier1::evaluate_collection_object(RawOperatorInput::new(id, raw, budget))?
            }
            OperatorId::Get | OperatorId::Has => {
                tier1::evaluate_path_object(RawOperatorInput::new(id, raw, budget))?
            }
            OperatorId::ConcatArrays => tier1::evaluate_concat_arrays(raw, budget)?,
            OperatorId::Base64Decode | OperatorId::Base64Encode => {
                tier1::evaluate_encoding_object(RawOperatorInput::new(id, raw, budget))?
            }
            OperatorId::Hmac | OperatorId::HashBucket | OperatorId::WeightedPick => {
                tier1::evaluate_hash_object(RawOperatorInput::new(id, raw, budget))?
            }
            OperatorId::RegexMatch | OperatorId::RegexTest => {
                tier1::evaluate_regex(RawOperatorInput::new(id, raw, budget))?
            }
            OperatorId::Uuid => OperatorEvaluator::evaluate_uuid(environment, budget)?,
            OperatorId::Count
            | OperatorId::Length
            | OperatorId::Sum
            | OperatorId::Avg
            | OperatorId::Min
            | OperatorId::Max => {
                let items = raw.as_array().ok_or_else(|| ExprError::NotACollection {
                    operator: id.name().to_string(),
                })?;
                if items.len() > MAX_ARRAY_ITEMS {
                    return Err(ExprError::CollectionTooLarge {
                        operator: id.name().to_string(),
                        items: items.len(),
                        limit: MAX_ARRAY_ITEMS,
                    });
                }
                budget.charge_steps(items.len())?;
                AggregateEvaluator::reduce_resolved(id.name(), items, items.len() as u64)?
            }
            OperatorId::Distinct | OperatorId::Slice | OperatorId::Sort | OperatorId::SortBy => {
                AggregateEvaluator::evaluate_collection_resolved(id, raw, budget)?
            }
            OperatorId::Pick => OperatorEvaluator::evaluate_pick_resolved(raw, budget)?,
            OperatorId::Math => OperatorEvaluator::evaluate_math_resolved(raw)?,
            OperatorId::Div
            | OperatorId::Ceil
            | OperatorId::Floor
            | OperatorId::Round
            | OperatorId::Trunc => tier1::evaluate_numeric_object(id, raw)?,
            OperatorId::Now => environment
                .execution
                .now
                .map(|value| Value::String(value.to_rfc3339()))
                .ok_or_else(|| ExprError::msg("$now requires a durable transition time"))?,
            OperatorId::Map
            | OperatorId::Filter
            | OperatorId::Find
            | OperatorId::Some
            | OperatorId::Every
            | OperatorId::FlatMap
            | OperatorId::GroupBy
            | OperatorId::CountBy
            | OperatorId::KeyBy
            | OperatorId::If => {
                return Err(ExprError::msg(format!(
                    "{} requires a compiled expression plan",
                    id.name()
                )));
            }
            _ => {
                let arguments: &[Value] = match raw {
                    Value::Array(items) => items,
                    other
                        if matches!(
                            id,
                            OperatorId::Not
                                | OperatorId::ToNumber
                                | OperatorId::ToInt
                                | OperatorId::ToDecimal
                                | OperatorId::ToString
                                | OperatorId::Upper
                                | OperatorId::Lower
                                | OperatorId::Sha256
                                | OperatorId::IsArray
                                | OperatorId::IsBool
                                | OperatorId::IsEmpty
                                | OperatorId::IsNull
                                | OperatorId::IsNumber
                                | OperatorId::IsObject
                                | OperatorId::IsString
                                | OperatorId::TypeOf
                                | OperatorId::Trim
                                | OperatorId::TrimStart
                                | OperatorId::TrimEnd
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
                        ) =>
                    {
                        SliceFromRef(other)
                    }
                    _ => {
                        return Err(ExprError::OperatorArity {
                            operator: id.name(),
                            expected: "an array of arguments",
                        });
                    }
                };
                budget.charge_steps(arguments.len())?;
                if matches!(id, OperatorId::All | OperatorId::Any) {
                    ExpressionResolver::ensure_strict_null_operands(
                        environment,
                        id.name(),
                        arguments.iter(),
                    )?;
                }
                match id {
                    OperatorId::All => OperatorEvaluator::evaluate_all(arguments)?,
                    OperatorId::Any => OperatorEvaluator::evaluate_any(arguments)?,
                    OperatorId::Not => OperatorEvaluator::evaluate_not(arguments)?,
                    OperatorId::Eq | OperatorId::Neq => {
                        OperatorEvaluator::evaluate_equality(id.name(), arguments)?
                    }
                    OperatorId::Lt | OperatorId::Lte | OperatorId::Gt | OperatorId::Gte => {
                        OperatorEvaluator::evaluate_ordering(id.name(), arguments)?
                    }
                    OperatorId::Concat => {
                        OperatorEvaluator::evaluate_concat_resolved(arguments, budget)?
                    }
                    OperatorId::Coalesce => {
                        OperatorEvaluator::evaluate_coalesce(arguments, budget)?
                    }
                    OperatorId::ToNumber => OperatorEvaluator::evaluate_tonumber(arguments)?,
                    OperatorId::ToInt => OperatorEvaluator::evaluate_toint(arguments)?,
                    OperatorId::ToDecimal => OperatorEvaluator::evaluate_todecimal(arguments)?,
                    OperatorId::ToString => OperatorEvaluator::evaluate_tostring(arguments)?,
                    OperatorId::Upper => OperatorEvaluator::evaluate_upper(arguments)?,
                    OperatorId::Lower => OperatorEvaluator::evaluate_lower(arguments)?,
                    OperatorId::Replace => OperatorEvaluator::evaluate_replace(arguments)?,
                    OperatorId::Contains => OperatorEvaluator::evaluate_contains(arguments)?,
                    OperatorId::Sha256 => OperatorEvaluator::evaluate_sha256(arguments)?,
                    OperatorId::Merge => {
                        OperatorEvaluator::evaluate_merge_resolved(arguments, budget)?
                    }
                    #[cfg(feature = "decimal")]
                    OperatorId::Decimal => unreachable!("decimal expressions compile to a program"),
                    _ => {
                        return Err(ExprError::UnknownOperator {
                            operator: id.name().to_string(),
                        });
                    }
                }
            }
        };
        budget.charge_output(&value)?;
        Ok(value)
    }

    pub(super) fn evaluate_fixed_resolved(
        id: OperatorId,
        arguments: &[Cow<'_, Value>],
        environment: &Env<'_>,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if matches!(
            id,
            OperatorId::Eq | OperatorId::Neq | OperatorId::In | OperatorId::Not | OperatorId::Xor
        ) {
            ExpressionResolver::ensure_strict_null_operands(
                environment,
                id.name(),
                arguments.iter().map(Cow::as_ref),
            )?;
        }
        budget.charge_steps(arguments.len())?;
        if extended::handles(id) {
            return extended::evaluate_fixed(id, arguments, budget);
        }
        if tier1::handles_fixed(id) {
            return tier1::evaluate_fixed_resolved(id, arguments, budget);
        }
        let value = match id {
            OperatorId::Not => Value::Bool(!ExpressionResolver::strict_truthy(
                environment,
                id.name(),
                arguments[0].as_ref(),
            )?),
            OperatorId::Eq | OperatorId::Neq => {
                let equal = JsonValue::canonical_eq(arguments[0].as_ref(), arguments[1].as_ref());
                Value::Bool(if id == OperatorId::Neq { !equal } else { equal })
            }
            OperatorId::Lt | OperatorId::Lte | OperatorId::Gt | OperatorId::Gte => {
                let ordering =
                    JsonValue::compare_numbers(arguments[0].as_ref(), arguments[1].as_ref())?;
                Value::Bool(match id {
                    OperatorId::Lt => ordering == Ordering::Less,
                    OperatorId::Lte => ordering != Ordering::Greater,
                    OperatorId::Gt => ordering == Ordering::Greater,
                    _ => ordering != Ordering::Less,
                })
            }
            OperatorId::Contains => {
                let source = Self::display_value(arguments[0].as_ref());
                let pattern = Self::display_value(arguments[1].as_ref());
                Value::Bool(source.contains(pattern.as_ref()))
            }
            OperatorId::Replace => {
                let source = Self::display_value(arguments[0].as_ref());
                let from = Self::display_value(arguments[1].as_ref());
                let to = Self::display_value(arguments[2].as_ref());
                budget.ensure_output_replace(source.as_ref(), from.as_ref(), to.as_ref())?;
                Value::String(source.replace(from.as_ref(), to.as_ref()))
            }
            OperatorId::ToNumber => {
                JsonValue::number_value(JsonValue::number(arguments[0].as_ref())?)
            }
            OperatorId::ToInt => {
                let number = JsonValue::number(arguments[0].as_ref())?;
                if !number.is_finite() {
                    return Err(ExprError::msg("$toInt cannot convert NaN or Infinity"));
                }
                let truncated = number.trunc();
                let upper_bound = 2_f64.powi(63);
                if truncated < i64::MIN as f64 || truncated >= upper_bound {
                    return Err(ExprError::msg(
                        "$toInt number exceeds 64-bit signed integer bounds",
                    ));
                }
                Value::Number(Number::from(truncated as i64))
            }
            OperatorId::ToDecimal => {
                budget.ensure_output_bytes(EvaluationBudget::serialized_size(
                    arguments[0].as_ref(),
                )?)?;
                arguments[0].as_ref().clone()
            }
            OperatorId::ToString => {
                let display = Self::display_value(arguments[0].as_ref());
                budget.ensure_output_string_parts([display.as_ref()])?;
                Value::String(display.into_owned())
            }
            OperatorId::Upper | OperatorId::Lower => {
                let display = Self::display_value(arguments[0].as_ref());
                let uppercase = id == OperatorId::Upper;
                budget.ensure_output_case_mapping(display.as_ref(), uppercase)?;
                Value::String(if uppercase {
                    display.to_uppercase()
                } else {
                    display.to_lowercase()
                })
            }
            OperatorId::Sha256 => {
                budget.ensure_output_string_parts([
                    "0000000000000000000000000000000000000000000000000000000000000000",
                ])?;
                Self::evaluate_sha256_value(arguments[0].as_ref())?
            }
            _ => {
                return Err(ExprError::UnknownOperator {
                    operator: id.name().to_string(),
                });
            }
        };
        Ok(value)
    }

    fn evaluate_math_resolved(raw: &Value) -> Result<Value, ExprError> {
        let expression =
            MathEvaluator::parse_shape(raw).map_err(|err| ExprError::msg(err.to_string()))?;
        let empty = Map::new();
        let vars = expression.vars.unwrap_or(&empty);
        MathEvaluator::evaluate(expression.formula, vars)
            .map_err(|err| ExprError::msg(err.to_string()))
    }

    fn evaluate_join_resolved(
        raw: &Value,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let object = raw.as_object().ok_or(ExprError::OperatorField {
            operator: "$join",
            field: "<object>".to_string(),
            issue: "must be an object",
        })?;
        let items =
            object
                .get("items")
                .and_then(Value::as_array)
                .ok_or(ExprError::OperatorField {
                    operator: "$join",
                    field: "items".to_string(),
                    issue: "must resolve to an array",
                })?;
        if items.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$join".into(),
                items: items.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
        let separator =
            object
                .get("separator")
                .and_then(Value::as_str)
                .ok_or(ExprError::OperatorField {
                    operator: "$join",
                    field: "separator".to_string(),
                    issue: "must be a string",
                })?;
        let skip_empty = object
            .get("skipEmpty")
            .map(|value| {
                value.as_bool().ok_or(ExprError::OperatorField {
                    operator: "$join",
                    field: "skipEmpty".to_string(),
                    issue: "must be a boolean",
                })
            })
            .transpose()?
            .unwrap_or(false);
        if items.iter().any(|item| item.as_str().is_none()) {
            return Err(ExprError::OperatorField {
                operator: "$join",
                field: "items".to_string(),
                issue: "must contain only strings",
            });
        }
        budget.charge_steps(items.len())?;
        budget.ensure_output_join(
            items
                .iter()
                .filter_map(Value::as_str)
                .filter(|text| !skip_empty || !text.is_empty()),
            separator,
        )?;
        let output_bytes = items
            .iter()
            .filter_map(Value::as_str)
            .filter(|text| !skip_empty || !text.is_empty())
            .map(str::len)
            .sum::<usize>()
            .saturating_add(
                separator.len().saturating_mul(
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|text| !skip_empty || !text.is_empty())
                        .count()
                        .saturating_sub(1),
                ),
            );
        if output_bytes > OperatorEvaluator::MAX_JOIN_OUTPUT_BYTES {
            return Err(ExprError::msg(format!(
                "$join output exceeds the {} byte limit",
                OperatorEvaluator::MAX_JOIN_OUTPUT_BYTES
            )));
        }
        let mut output = String::new();
        let mut emitted = 0usize;
        for item in items.iter().filter_map(Value::as_str) {
            if skip_empty && item.is_empty() {
                continue;
            }
            if emitted > 0 {
                output.push_str(separator);
            }
            output.push_str(item);
            emitted += 1;
        }
        Ok(Value::String(output))
    }

    fn evaluate_pick_resolved(raw: &Value, budget: &EvaluationBudget) -> Result<Value, ExprError> {
        let object = raw.as_object().ok_or(ExprError::OperatorField {
            operator: "$pick",
            field: "<object>".to_string(),
            issue: "must be an object",
        })?;
        let from = object.get("from").ok_or(ExprError::OperatorField {
            operator: "$pick",
            field: "from".to_string(),
            issue: "is required",
        })?;
        if from.is_null() {
            return Ok(Value::Null);
        }
        let source = from.as_object().ok_or(ExprError::OperatorField {
            operator: "$pick",
            field: "from".to_string(),
            issue: "must resolve to an object",
        })?;
        let keys =
            object
                .get("keys")
                .and_then(Value::as_array)
                .ok_or(ExprError::OperatorField {
                    operator: "$pick",
                    field: "keys".to_string(),
                    issue: "must resolve to an array",
                })?;
        let mut output = Map::new();
        let mut output_bytes = 2usize;
        for key in keys {
            let key = key.as_str().ok_or(ExprError::OperatorField {
                operator: "$pick",
                field: "keys".to_string(),
                issue: "must contain only strings",
            })?;
            if let Some(value) = source.get(key) {
                OperatorEvaluator::insert_output_field(
                    &mut output,
                    &mut output_bytes,
                    key,
                    value,
                    budget,
                )?;
            }
        }
        Ok(Value::Object(output))
    }

    fn evaluate_merge_resolved(
        arguments: &[Value],
        budget: &EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if arguments.is_empty() {
            return Err(ExprError::OperatorArity {
                operator: "$merge",
                expected: "one or more objects",
            });
        }
        let mut merged = Map::new();
        let mut output_bytes = 2usize;
        for argument in arguments {
            let object = argument.as_object().ok_or(ExprError::OperatorField {
                operator: "$merge",
                field: "arguments".to_string(),
                issue: "must contain only objects",
            })?;
            for (key, value) in object {
                OperatorEvaluator::insert_output_field(
                    &mut merged,
                    &mut output_bytes,
                    key,
                    value,
                    budget,
                )?;
            }
        }
        Ok(Value::Object(merged))
    }

    fn insert_output_field(
        output: &mut Map<String, Value>,
        serialized_bytes: &mut usize,
        key: &str,
        value: &Value,
        budget: &EvaluationBudget,
    ) -> Result<(), ExprError> {
        if let Some(previous) = output.get(key) {
            budget.ensure_output_object_replace(serialized_bytes, previous, value)?;
        } else {
            budget.ensure_output_object_append(serialized_bytes, output.is_empty(), key, value)?;
        }
        output.insert(key.to_string(), value.clone());
        Ok(())
    }

    fn evaluate_concat_resolved(
        values: &[Value],
        budget: &EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if values.iter().all(Value::is_string) {
            budget.ensure_output_string_parts(values.iter().filter_map(Value::as_str))?;
            let total = values
                .iter()
                .filter_map(Value::as_str)
                .map(str::len)
                .sum::<usize>();
            let mut output = String::with_capacity(total);
            for value in values {
                if let Some(text) = value.as_str() {
                    output.push_str(text);
                }
            }
            return Ok(Value::String(output));
        }
        budget.ensure_output_string_parts(values.iter().map(OperatorEvaluator::display_value))?;
        let total = values
            .iter()
            .map(OperatorEvaluator::display_value)
            .map(|text| text.len())
            .sum::<usize>();
        let mut output = String::with_capacity(total);
        for value in values {
            output.push_str(OperatorEvaluator::display_value(value).as_ref());
        }
        Ok(Value::String(output))
    }

    fn evaluate_if(
        arguments: &[Value],
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if arguments.len() != 3 {
            return Err(ExprError::msg("$if requires condition, then and else"));
        }
        budget.charge_steps(1)?;
        let condition = ExpressionResolver::resolve_owned_at_with_budget(
            &arguments[0],
            environment,
            depth + 1,
            budget,
        )?;
        ExpressionResolver::ensure_strict_null_operands(environment, "$if", IterOnce(&condition))?;
        let value = if ExpressionResolver::strict_truthy(environment, "$if", &condition)? {
            ExpressionResolver::resolve_inner_with_budget(
                &arguments[1],
                environment,
                depth + 1,
                budget,
            )?
        } else {
            ExpressionResolver::resolve_inner_with_budget(
                &arguments[2],
                environment,
                depth + 1,
                budget,
            )?
        };
        budget.ensure_output_bytes(EvaluationBudget::serialized_size(value.as_ref())?)?;
        Ok(value.into_owned())
    }

    fn evaluate_merge(
        arguments: &[Value],
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if arguments.is_empty() {
            return Err(ExprError::msg("$merge requires objects"));
        }
        budget.charge_steps(arguments.len())?;
        let mut merged = Map::new();
        let mut output_bytes = 2usize;
        for argument in arguments {
            let resolved = ExpressionResolver::resolve_owned_at_with_budget(
                argument,
                environment,
                depth + 1,
                budget,
            )?;
            let object = resolved
                .as_object()
                .ok_or_else(|| ExprError::msg("$merge arguments must resolve to objects"))?;
            for (key, value) in object {
                OperatorEvaluator::insert_output_field(
                    &mut merged,
                    &mut output_bytes,
                    key,
                    value,
                    budget,
                )?;
            }
        }
        Ok(Value::Object(merged))
    }

    fn evaluate_all(values: &[Value]) -> Result<Value, ExprError> {
        if values.is_empty() {
            return Err(ExprError::msg("$all requires a non-empty array"));
        }
        Ok(Value::Bool(values.iter().all(JsonValue::truthy)))
    }

    fn evaluate_any(values: &[Value]) -> Result<Value, ExprError> {
        if values.is_empty() {
            return Err(ExprError::msg("$any requires a non-empty array"));
        }
        Ok(Value::Bool(values.iter().any(JsonValue::truthy)))
    }

    fn evaluate_not(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$not requires one argument"));
        }
        Ok(Value::Bool(!JsonValue::truthy(&values[0])))
    }

    fn evaluate_equality(operator: &str, values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 2 {
            return Err(ExprError::msg(format!("{operator} requires two arguments")));
        }
        let equal = JsonValue::canonical_eq(&values[0], &values[1]);
        Ok(Value::Bool(if operator == "$neq" { !equal } else { equal }))
    }

    fn evaluate_ordering(operator: &str, values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 2 {
            return Err(ExprError::msg(format!("{operator} requires two arguments")));
        }
        let ordering = JsonValue::compare_numbers(&values[0], &values[1])?;
        Ok(Value::Bool(match operator {
            "$lt" => ordering == Ordering::Less,
            "$lte" => ordering != Ordering::Greater,
            "$gt" => ordering == Ordering::Greater,
            _ => ordering != Ordering::Less,
        }))
    }

    fn display_value(value: &Value) -> Cow<'_, str> {
        match value {
            Value::String(text) => Cow::Borrowed(text),
            Value::Null => Cow::Borrowed("null"),
            other => Cow::Owned(other.to_string()),
        }
    }

    fn evaluate_coalesce(values: &[Value], budget: &EvaluationBudget) -> Result<Value, ExprError> {
        if values.is_empty() {
            return Err(ExprError::msg("$coalesce requires a non-empty array"));
        }
        for value in values {
            if !value.is_null() && value.as_str() != Some("") {
                budget.ensure_output_bytes(EvaluationBudget::serialized_size(value)?)?;
                return Ok(value.clone());
            }
        }
        let value = values
            .last()
            .ok_or_else(|| ExprError::msg("$coalesce requires a non-empty array"))?;
        budget.ensure_output_bytes(EvaluationBudget::serialized_size(value)?)?;
        Ok(value.clone())
    }

    fn evaluate_tonumber(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$toNumber requires one argument"));
        }
        Ok(JsonValue::number_value(JsonValue::number(&values[0])?))
    }

    fn evaluate_toint(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$toInt requires one argument"));
        }
        let value = JsonValue::number(&values[0])?;
        if !value.is_finite() {
            return Err(ExprError::msg("$toInt cannot convert NaN or Infinity"));
        }
        let truncated = value.trunc();
        let upper_bound = 2_f64.powi(63);
        if truncated < i64::MIN as f64 || truncated >= upper_bound {
            return Err(ExprError::msg(format!(
                "number {value} exceeds 64-bit signed integer bounds",
                value = "<redacted>"
            )));
        }
        Ok(Value::Number(Number::from(truncated as i64)))
    }

    fn evaluate_todecimal(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$toDecimal requires one argument"));
        }
        Ok(values[0].clone())
    }

    fn evaluate_tostring(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$toString requires one argument"));
        }
        Ok(Value::String(
            OperatorEvaluator::display_value(&values[0]).into_owned(),
        ))
    }

    fn evaluate_upper(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$upper requires one argument"));
        }
        Ok(Value::String(
            OperatorEvaluator::display_value(&values[0]).to_uppercase(),
        ))
    }

    fn evaluate_lower(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$lower requires one argument"));
        }
        Ok(Value::String(
            OperatorEvaluator::display_value(&values[0]).to_lowercase(),
        ))
    }

    fn evaluate_replace(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 3 {
            return Err(ExprError::msg("$replace requires three arguments"));
        }
        let source = OperatorEvaluator::display_value(&values[0]);
        let from = OperatorEvaluator::display_value(&values[1]);
        let to = OperatorEvaluator::display_value(&values[2]);
        Ok(Value::String(source.replace(from.as_ref(), to.as_ref())))
    }

    fn evaluate_contains(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 2 {
            return Err(ExprError::msg("$contains requires two arguments"));
        }
        let source = OperatorEvaluator::display_value(&values[0]);
        let pattern = OperatorEvaluator::display_value(&values[1]);
        Ok(Value::Bool(source.contains(pattern.as_ref())))
    }

    fn evaluate_sha256(values: &[Value]) -> Result<Value, ExprError> {
        if values.len() != 1 {
            return Err(ExprError::msg("$sha256 requires one argument"));
        }
        OperatorEvaluator::evaluate_sha256_value(&values[0])
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    fn evaluate_sha256_value(value: &Value) -> Result<Value, ExprError> {
        let value = if let Value::Object(config) = value
            && (config.contains_key("source") || config.contains_key("paths"))
        {
            let source = config
                .get("source")
                .ok_or_else(|| ExprError::msg("$sha256 source is required"))?;
            let paths = config
                .get("paths")
                .and_then(Value::as_array)
                .ok_or_else(|| ExprError::msg("$sha256 paths must be an array"))?;
            let paths = paths
                .iter()
                .map(|path| {
                    path.as_str()
                        .map(str::to_string)
                        .ok_or_else(|| ExprError::msg("$sha256 paths must contain only strings"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            OperatorEvaluator::project_hash_value(source, &paths)?
        } else {
            JsonValue::canonicalize_json(value)
        };
        let data = serde_json::to_vec(&value).expect("JSON values are serializable");
        let digest = Sha256::digest(&data);
        Ok(Value::String(hex::encode(digest)))
    }

    fn project_hash_value(source: &Value, paths: &[String]) -> Result<Value, ExprError> {
        if paths.is_empty() {
            return Err(ExprError::msg("$sha256 paths must not be empty"));
        }
        if paths.len() == 1 && paths[0].trim() == "*" {
            return Ok(JsonValue::canonicalize_json(source));
        }
        if paths.iter().any(|path| path.trim() == "*") {
            return Err(ExprError::msg(
                "$sha256 wildcard path must be the only path",
            ));
        }

        let mut projected = Map::new();
        for path in paths {
            let path = path.trim();
            if path.is_empty() || path.contains('[') || path.contains(']') {
                return Err(ExprError::msg(format!(
                    "$sha256 path \"{path}\" is invalid"
                )));
            }
            let value = PathSegments::lookup_path(source, path).map_err(|_error| {
                ExprError::msg(format!(
                    "$sha256 path \"{path}\": {error}",
                    error = "<redacted>"
                ))
            })?;
            OperatorEvaluator::insert_projected_path(&mut projected, path, value.clone())?;
        }
        Ok(JsonValue::canonicalize_json(&Value::Object(projected)))
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: split always yields a segment."
    )]
    fn insert_projected_path(
        root: &mut Map<String, Value>,
        path: &str,
        value: Value,
    ) -> Result<(), ExprError> {
        let segments = path.split('.').collect::<Vec<_>>();
        let mut current = root;
        for segment in &segments[..segments.len().saturating_sub(1)] {
            let entry = current
                .entry((*segment).to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            current = entry.as_object_mut().ok_or_else(|| {
                ExprError::msg(format!("$sha256 path \"{path}\" overlaps another path"))
            })?;
        }
        let leaf = segments.last().expect("split always yields a segment");
        if let Some(existing) = current.get(*leaf)
            && existing.is_object() != value.is_object()
        {
            return Err(ExprError::msg(format!(
                "$sha256 path \"{path}\" overlaps another path"
            )));
        }
        current.insert((*leaf).to_string(), value);
        Ok(())
    }

    fn evaluate_math(
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let resolved_raw =
            ExpressionResolver::resolve_inner_with_budget(raw, environment, depth + 1, budget)?;
        let expression = MathEvaluator::parse_shape(resolved_raw.as_ref())
            .map_err(|err| ExprError::msg(err.to_string()))?;
        let empty = Map::new();
        let vars = expression.vars.unwrap_or(&empty);
        MathEvaluator::evaluate(expression.formula, vars)
            .map_err(|err| ExprError::msg(err.to_string()))
    }

    fn array_primitive_parts<'a>(
        operator: &str,
        raw: &'a Value,
    ) -> Result<(&'a Value, &'a Value), ExprError> {
        let map = raw.as_object().ok_or_else(|| {
            ExprError::msg(format!(
                "{operator} requires an object with \"from\" and a predicate"
            ))
        })?;
        let from = map
            .get("from")
            .ok_or_else(|| ExprError::msg(format!("{operator} requires \"from\"")))?;
        let key = if operator == "$map" { "to" } else { "where" };
        let predicate = map.get(key).ok_or_else(|| {
            ExprError::msg(format!("{operator} requires \"{key}\"", key = "<redacted>"))
        })?;
        Ok((from, predicate))
    }

    fn evaluate_array_primitive(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let (from_raw, predicate) = OperatorEvaluator::array_primitive_parts(operator, raw)?;
        let from = ExpressionResolver::resolve_inner_with_budget(
            from_raw,
            environment,
            depth + 1,
            budget,
        )?;
        let items = from.as_array().ok_or_else(|| {
            ExprError::msg(format!("{operator} \"from\" must resolve to an array"))
        })?;
        if items.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: operator.to_string(),
                items: items.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }

        match operator {
            "$map" => {
                let mut out = Vec::new();
                let mut output_bytes = 2usize;
                for item in items {
                    budget.charge_steps(1)?;
                    let scoped = environment.with_item(item);
                    let mapped = ExpressionResolver::resolve_inner_with_budget(
                        predicate,
                        &scoped,
                        depth + 1,
                        budget,
                    )?;
                    budget.ensure_output_array_append(
                        &mut output_bytes,
                        out.is_empty(),
                        mapped.as_ref(),
                    )?;
                    out.push(mapped.into_owned());
                }
                Ok(Value::Array(out))
            }
            "$find" => {
                for item in items {
                    budget.charge_steps(1)?;
                    let scoped = environment.with_item(item);
                    let value = ExpressionResolver::resolve_inner_with_budget(
                        predicate,
                        &scoped,
                        depth + 1,
                        budget,
                    )?;
                    if ExpressionResolver::strict_truthy(environment, "$find", value.as_ref())? {
                        budget.ensure_output_bytes(EvaluationBudget::serialized_size(item)?)?;
                        return Ok(item.clone());
                    }
                }
                Ok(Value::Null)
            }
            _ => {
                let mut out = Vec::new();
                let mut output_bytes = 2usize;
                for item in items {
                    budget.charge_steps(1)?;
                    let scoped = environment.with_item(item);
                    let value = ExpressionResolver::resolve_inner_with_budget(
                        predicate,
                        &scoped,
                        depth + 1,
                        budget,
                    )?;
                    if ExpressionResolver::strict_truthy(environment, "$filter", value.as_ref())? {
                        budget.ensure_output_array_append(
                            &mut output_bytes,
                            out.is_empty(),
                            item,
                        )?;
                        out.push(item.clone());
                    }
                }
                Ok(Value::Array(out))
            }
        }
    }

    fn evaluate_pick(
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let map = raw
            .as_object()
            .ok_or_else(|| ExprError::msg("$pick requires an object with \"from\" and \"keys\""))?;
        let from_raw = map
            .get("from")
            .ok_or_else(|| ExprError::msg("$pick requires \"from\""))?;
        let keys_raw = map
            .get("keys")
            .ok_or_else(|| ExprError::msg("$pick requires \"keys\""))?;

        let from = ExpressionResolver::resolve_inner_with_budget(
            from_raw,
            environment,
            depth + 1,
            budget,
        )?;
        if from.is_null() {
            return Ok(Value::Null);
        }
        let source = from
            .as_object()
            .ok_or_else(|| ExprError::msg("$pick \"from\" must resolve to an object"))?;
        let keys = ExpressionResolver::resolve_inner_with_budget(
            keys_raw,
            environment,
            depth + 1,
            budget,
        )?;
        let keys = keys
            .as_array()
            .ok_or_else(|| ExprError::msg("$pick \"keys\" must resolve to an array"))?;

        let mut out = Map::new();
        let mut output_bytes = 2usize;
        budget.charge_steps(keys.len())?;
        for key in keys {
            let key = key
                .as_str()
                .ok_or_else(|| ExprError::msg("$pick keys must be strings"))?;
            if let Some(value) = source.get(key) {
                OperatorEvaluator::insert_output_field(
                    &mut out,
                    &mut output_bytes,
                    key,
                    value,
                    budget,
                )?;
            }
        }
        Ok(Value::Object(out))
    }
}

impl OperatorEvaluator {
    pub(super) fn evaluate_operator_at(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
    ) -> Result<Value, ExprError> {
        let mut budget = EvaluationBudget::new(EvaluationLimits::default())?;
        OperatorEvaluator::evaluate_operator_at_with_budget(
            operator,
            raw,
            environment,
            depth,
            &mut budget,
        )
    }

    pub(super) fn evaluate_operator_at_with_budget(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if depth > MAX_DEPTH {
            return Err(ExprError::msg(format!(
                "expression nests deeper than the {MAX_DEPTH} level limit"
            )));
        }
        let operator = AtReference::normalize_dsl_operator(operator);
        let operator = operator.as_ref();

        if let Some(descriptor) = OperatorCatalog::lookup(operator)
            && extended::handles(descriptor.id)
        {
            let value = extended::evaluate_raw(descriptor.id, raw, environment, depth, budget)?;
            budget.charge_output(&value)?;
            return Ok(value);
        }

        if let Some(descriptor) = OperatorCatalog::lookup(operator)
            && date_time::handles(descriptor.id)
        {
            let value = date_time::evaluate_raw(descriptor.id, raw, environment, depth, budget)?;
            budget.charge_output(&value)?;
            return Ok(value);
        }

        let value = match operator {
            "$math" => OperatorEvaluator::evaluate_math(raw, environment, depth, budget)?,
            #[cfg(feature = "decimal")]
            "$decimal" => evaluate_decimal_raw(raw, environment, depth, budget)?,
            "$join" => OperatorEvaluator::evaluate_join(raw, environment, depth, budget)?,
            "$filter" | "$find" | "$map" => OperatorEvaluator::evaluate_array_primitive(
                operator,
                raw,
                environment,
                depth,
                budget,
            )?,
            "$count" | "$sum" | "$avg" | "$min" | "$max" | "$length" => {
                AggregateEvaluator::evaluate_aggregate_with_budget(
                    operator,
                    raw,
                    environment,
                    depth,
                    budget,
                )?
            }
            "$distinct" | "$sort" | "$slice" => {
                AggregateEvaluator::evaluate_collection_with_budget(
                    operator,
                    raw,
                    environment,
                    depth,
                    budget,
                )?
            }
            "$pick" => OperatorEvaluator::evaluate_pick(raw, environment, depth, budget)?,
            _ => OperatorEvaluator::evaluate_scalar_operator_at(
                operator,
                raw,
                environment,
                depth,
                budget,
            )?,
        };
        budget.charge_output(&value)?;
        Ok(value)
    }

    fn evaluate_scalar_operator_at(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        if let Some(descriptor) = OperatorCatalog::lookup(operator) {
            let expected = match descriptor.shape {
                OperatorShape::Unary => Some(1),
                OperatorShape::FixedArray(expected) if expected > 0 && expected <= 3 => {
                    Some(expected)
                }
                _ => None,
            };
            if descriptor.id != OperatorId::If
                && let Some(expected) = expected
            {
                let raw_arguments = match (descriptor.shape, raw.as_array()) {
                    (OperatorShape::Unary, Some(arguments)) => arguments,
                    (OperatorShape::Unary, None) => SliceFromRef(raw),
                    (OperatorShape::FixedArray(_), Some(arguments)) => arguments,
                    (OperatorShape::FixedArray(_), None) => {
                        return Err(ExprError::OperatorArity {
                            operator: descriptor.name,
                            expected: "an array of arguments",
                        });
                    }
                    _ => &[],
                };
                if raw_arguments.len() != expected {
                    return Err(ExprError::OperatorArity {
                        operator: descriptor.name,
                        expected: "the declared number of arguments",
                    });
                }
                let mut resolved: [Cow<'_, Value>; 3] = ArrayFromFn(|_| Cow::Owned(Value::Null));
                for (target, argument) in resolved.iter_mut().zip(raw_arguments) {
                    *target = ExpressionResolver::resolve_inner_with_budget(
                        argument,
                        environment,
                        depth + 1,
                        budget,
                    )?;
                }
                return OperatorEvaluator::evaluate_fixed_resolved(
                    descriptor.id,
                    &resolved[..expected],
                    environment,
                    budget,
                );
            }
        }

        let arguments: &[Value] = match raw {
            Value::Array(items) => items,
            other
                if operator == "$not"
                    || matches!(
                        operator,
                        "$tonumber"
                            | "$toint"
                            | "$todecimal"
                            | "$tostring"
                            | "$upper"
                            | "$lower"
                            | "$sha256"
                            | "$now"
                    ) =>
            {
                SliceFromRef(other)
            }
            _ => {
                return Err(ExprError::msg(format!(
                    "operator {operator} requires an array"
                )));
            }
        };

        if operator == "$if" {
            return OperatorEvaluator::evaluate_if(arguments, environment, depth, budget);
        }
        if operator == "$merge" {
            return OperatorEvaluator::evaluate_merge(arguments, environment, depth, budget);
        }

        budget.charge_steps(arguments.len())?;
        let mut values = Vec::with_capacity(arguments.len());
        for argument in arguments {
            values.push(ExpressionResolver::resolve_owned_at_with_budget(
                argument,
                environment,
                depth + 1,
                budget,
            )?);
        }

        if matches!(operator, "$all" | "$any") {
            ExpressionResolver::ensure_strict_null_operands(
                environment,
                if operator == "$all" { "$all" } else { "$any" },
                values.iter(),
            )?;
        }

        match operator {
            "$now" => environment
                .execution
                .now
                .map(|value| Value::String(value.to_rfc3339()))
                .ok_or_else(|| ExprError::msg("$now requires a durable transition time")),
            "$all" => OperatorEvaluator::evaluate_all(&values),
            "$any" => OperatorEvaluator::evaluate_any(&values),
            "$not" => OperatorEvaluator::evaluate_not(&values),
            "$eq" | "$neq" => OperatorEvaluator::evaluate_equality(operator, &values),
            "$lt" | "$lte" | "$gt" | "$gte" => {
                OperatorEvaluator::evaluate_ordering(operator, &values)
            }
            "$concat" => OperatorEvaluator::evaluate_concat_resolved(&values, budget),
            "$coalesce" => OperatorEvaluator::evaluate_coalesce(&values, budget),
            "$tonumber" => OperatorEvaluator::evaluate_tonumber(&values),
            "$toint" => OperatorEvaluator::evaluate_toint(&values),
            "$todecimal" => OperatorEvaluator::evaluate_todecimal(&values),
            "$tostring" => OperatorEvaluator::evaluate_tostring(&values),
            "$upper" => OperatorEvaluator::evaluate_upper(&values),
            "$lower" => OperatorEvaluator::evaluate_lower(&values),
            "$replace" => OperatorEvaluator::evaluate_replace(&values),
            "$contains" => OperatorEvaluator::evaluate_contains(&values),
            "$sha256" => OperatorEvaluator::evaluate_sha256(&values),
            _ => Err(ExprError::msg(format!(
                "unsupported operator \"{operator}\""
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Env, ExprError, MAX_ARRAY_ITEMS, MAX_DEPTH, Map, OperatorEvaluator};
    use crate::{Environment, Expr};
    use serde_json::{Value, json};

    fn assert_redacted_message(error: &ExprError, reason: &str) {
        let ExprError::Message(message) = error else {
            panic!("operator validation uses a message error");
        };
        assert!(message.contains(reason));
        assert_eq!(error.to_string(), "<redacted>");
    }

    fn env() -> Environment {
        Environment {
            event: json!({"n": 2, "list": [1, 2]}),
            ..Environment::default()
        }
    }

    #[test]
    fn display_values_preserve_strings_and_render_json_values() {
        // Arrange
        let cases = [
            (json!("texto"), "texto"),
            (json!(null), "null"),
            (json!(3), "3"),
            (json!([1]), "[1]"),
        ];

        // Act
        let rendered: Vec<String> = cases
            .iter()
            .map(|(value, _)| OperatorEvaluator::display_value(value).into_owned())
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(rendered) {
            assert_eq!(actual, *expected);
        }
    }

    fn run(operator: &str, raw: &Value) -> Result<Value, ExprError> {
        let environment = env();
        OperatorEvaluator::evaluate_operator(operator, raw, &environment.as_env())
    }

    #[test]
    fn compiled_reduce_uses_item_and_accumulator_references() {
        let expression = Expr::compile(&json!({
            "$reduce": {
                "from": "@event.values",
                "initial": {"sum": 0},
                "with": {
                    "$set": {
                        "from": "@accumulator",
                        "path": "sum",
                        "value": {"$add": ["@accumulator.sum", "@item"]}
                    }
                }
            }
        }))
        .expect("reduce expression");
        let environment = Environment {
            event: json!({"values": [1, 2, 3]}),
            ..Environment::default()
        };

        assert_eq!(
            expression.evaluate(&environment.as_env()).expect("reduce"),
            json!({"sum": 6})
        );
    }

    #[test]
    fn projected_aggregate_filters_and_selects_in_item_scope() {
        let expression = Expr::compile(&json!({
            "$sumBy": {
                "from": "@event.items",
                "select": "@item.amount",
                "where": {"$gt": ["@item.amount", 1]}
            }
        }))
        .expect("projected aggregate");
        let environment = Environment {
            event: json!({"items": [{"amount": 1}, {"amount": 2}, {"amount": 3}]}),
            ..Environment::default()
        };

        assert_eq!(
            expression.evaluate(&environment.as_env()).expect("sum by"),
            json!(5)
        );
    }

    #[test]
    fn merging_values_that_are_not_objects_is_rejected() {
        // Arrange
        let raw = json!([{"a": 1}, 2]);

        // Act
        let result = run("$merge", &raw);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_array_primitive_without_its_predicate_is_rejected() {
        // Arrange
        let missing_from = json!({"where": true});
        let missing_predicate = json!({"from": [1, 2]});

        // Act
        let no_from = run("$filter", &missing_from);
        let no_where = run("$filter", &missing_predicate);

        // Assert
        assert!(no_from.is_err());
        assert!(no_where.is_err());
    }

    #[test]
    fn a_math_expression_that_cannot_be_evaluated_is_reported() {
        // Arrange
        let raw = json!({"formula": "1 +"});

        // Act
        let result = run("$math", &raw);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn picking_with_an_unusable_source_or_keys_is_rejected() {
        // Arrange
        let missing_from = json!({"keys": ["a"]});
        let keys_not_array = json!({"from": {"a": 1}, "keys": "a"});
        let key_not_string = json!({"from": {"a": 1}, "keys": [7]});

        // Act
        let no_from = run("$pick", &missing_from);
        let bad_keys = run("$pick", &keys_not_array);
        let bad_key = run("$pick", &key_not_string);

        // Assert
        assert!(no_from.is_err());
        assert!(bad_keys.is_err());
        assert!(bad_key.is_err());
    }

    #[test]
    fn a_projected_path_that_runs_through_a_scalar_is_rejected() {
        // Arrange
        let mut projected = Map::new();
        OperatorEvaluator::insert_projected_path(&mut projected, "a", json!(1)).expect("inserts");

        // Act
        let result = OperatorEvaluator::insert_projected_path(&mut projected, "a.b", json!(2));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_operator_that_needs_an_array_rejects_a_bare_argument() {
        // Arrange
        let raw = json!(5);

        // Act
        let result = run("$eq", &raw);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_operator_evaluated_past_the_depth_limit_is_rejected() {
        // Arrange
        let environment = env();

        // Act
        let result = OperatorEvaluator::evaluate_operator_at(
            "$eq",
            &json!([1, 1]),
            &environment.as_env(),
            MAX_DEPTH + 1,
        );

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn picking_from_a_null_source_stays_null() {
        // Arrange
        let raw = json!({"from": null, "keys": ["a"]});

        // Act
        let result = run("$pick", &raw);

        // Assert
        assert_eq!(result.expect("picks"), Value::Null);
    }

    #[test]
    fn hash_paths_that_overlap_each_other_are_rejected() {
        // Arrange
        let source = json!({"a": {"b": 1}});
        let nested_under_scalar = json!([{"source": source, "paths": ["a.b", "a.b.c"]}]);
        let mut projected = Map::new();
        OperatorEvaluator::insert_projected_path(&mut projected, "a.b", json!(1)).expect("inserts");

        // Act
        let scalar_branch = run("$sha256", &nested_under_scalar);
        let leaf_conflict = OperatorEvaluator::insert_projected_path(&mut projected, "a", json!(1));

        // Assert
        assert!(scalar_branch.is_err());
        assert!(leaf_conflict.is_err());
    }
    #[test]
    fn an_array_operator_over_too_many_items_is_rejected() {
        // Arrange
        let items: Vec<Value> = (0..=MAX_ARRAY_ITEMS).map(|index| json!(index)).collect();
        let raw = json!({"from": items, "where": true});

        // Act
        let result = run("$filter", &raw);

        // Assert
        assert!(matches!(
            result,
            Err(ExprError::CollectionTooLarge {
                operator,
                items,
                limit,
            }) if operator == "$filter" && items == MAX_ARRAY_ITEMS + 1 && limit == MAX_ARRAY_ITEMS
        ));
    }

    #[test]
    fn an_array_primitive_operator_requires_an_object_shape() {
        // Arrange
        let raw = json!([1, 2]);

        // Act
        let result = run("$map", &raw);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_array_operator_requires_an_array_source_within_the_item_limit() {
        // Arrange
        let not_an_array = json!({"from": 1, "where": true});
        let missing_from = json!({"where": true});

        // Act
        let shape_result = run("$filter", &not_an_array);
        let from_result = run("$filter", &missing_from);

        // Assert
        assert!(shape_result.is_err());
        assert!(from_result.is_err());
    }

    #[test]
    fn the_array_primitive_operators_walk_their_source() {
        // Arrange
        let filtered = json!({"from": [1, 2, 3], "where": {"$gt": ["@item", 1]}});
        let mapped = json!({"from": [1, 2], "to": {"$toString": ["@item"]}});
        let found = json!({"from": [1, 2], "where": {"$eq": ["@item", 2]}});
        let not_found = json!({"from": [1], "where": {"$eq": ["@item", 9]}});

        // Act
        let filter = run("$filter", &filtered).expect("evaluates");
        let map = run("$map", &mapped).expect("evaluates");
        let find = run("$find", &found).expect("evaluates");
        let missing = run("$find", &not_found).expect("evaluates");

        // Assert
        assert_eq!(filter, json!([2, 3]));
        assert_eq!(map, json!(["1", "2"]));
        assert_eq!(find, json!(2));
        assert_eq!(missing, json!(null));
    }

    #[test]
    fn the_pick_operator_requires_an_object_source_and_a_key_list() {
        // Arrange
        let missing_keys = json!({"from": {"a": 1}});
        let not_an_object = json!({"from": 1, "keys": ["a"]});

        // Act
        let keys_result = run("$pick", &missing_keys);
        let shape_result = run("$pick", &not_an_object);

        // Assert
        assert!(keys_result.is_err());
        assert!(shape_result.is_err());
    }

    #[test]
    fn join_preserves_order_and_requires_explicit_strings() {
        // Arrange
        let items = json!({"items": ["a", "", "b"], "separator": ",", "skipEmpty": true});
        let invalid_items = json!({"items": [1], "separator": ","});

        // Act
        let joined = run("$join", &items).expect("join");
        let invalid = run("$join", &invalid_items);

        // Assert
        assert_eq!(joined, json!("a,b"));
        assert!(invalid.is_err());
    }

    #[test]
    fn date_operators_use_a_tagged_calendar_value() {
        // Arrange
        let parse_input = json!({"value": "29/02/2024", "format": "DD/MM/YYYY"});
        let compare_input = json!({
            "left": {"__flektor_date": "2024-03-01"},
            "right": {"__flektor_date": "2024-02-29"}
        });

        // Act
        let parsed = run("$dateParse", &parse_input).expect("date parse");
        let formatted = run(
            "$dateFormat",
            &json!({"value": &parsed, "format": "YYYYMMDD"}),
        )
        .expect("date format");
        let order = run("$dateCompare", &compare_input).expect("date compare");

        // Assert
        assert_eq!(parsed, json!({"__flektor_date": "2024-02-29"}));
        assert_eq!(formatted, json!("20240229"));
        assert_eq!(order, json!(1));
    }

    #[test]
    fn invalid_dates_and_date_overflow_are_rejected() {
        // Arrange
        let invalid_date = json!({"value": "29/02/2023", "format": "DD/MM/YYYY"});
        let overflowing_date = json!({"value": {"__flektor_date": "+999999-12-31"}, "days": 1});

        // Act
        let parse_result = run("$dateParse", &invalid_date);
        let add_result = run("$dateAddDays", &overflowing_date);

        // Assert
        assert!(parse_result.is_err());
        assert!(add_result.is_err());
    }

    #[test]
    fn every_single_argument_operator_rejects_the_wrong_arity() {
        // Arrange
        let cases = [
            ("$toInt", json!([1, 2])),
            ("$toDecimal", json!([1, 2])),
            ("$toString", json!([1, 2])),
            ("$upper", json!(["a", "b"])),
            ("$lower", json!(["a", "b"])),
            ("$sha256", json!(["a", "b", "c"])),
            ("$replace", json!(["a", "b"])),
            ("$contains", json!(["a"])),
        ];

        // Act
        let results: Vec<Result<Value, ExprError>> = cases
            .iter()
            .map(|(operator, raw)| run(operator, raw))
            .collect();

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn a_math_expression_is_evaluated_through_its_formula() {
        // Arrange
        let raw = json!({"formula": "a + b", "vars": {"a": 1, "b": 2}});

        // Act
        let result = run("$math", &raw).expect("evaluates");

        // Assert
        assert_eq!(result.as_f64(), Some(3.0));
    }

    #[test]
    fn a_malformed_math_expression_is_rejected() {
        // Arrange
        let raw = json!(1);

        // Act
        let result = run("$math", &raw);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn sha256_can_project_a_subset_of_paths_before_hashing() {
        // Arrange
        let raw = json!([{"source": {"a": 1, "b": 2}, "paths": ["a"]}]);
        let other = json!([{"source": {"a": 9, "b": 2}, "paths": ["a"]}]);
        let same = json!([{"source": {"a": 1, "b": 99}, "paths": ["a"]}]);

        // Act
        let digest = run("$sha256", &raw).expect("evaluates");
        let different = run("$sha256", &other).expect("evaluates");
        let unchanged = run("$sha256", &same).expect("evaluates");

        // Assert
        assert_ne!(digest, different);
        assert_eq!(digest, unchanged);
    }

    #[test]
    fn a_sha256_projection_validates_its_path_list() {
        // Arrange
        let invalid = json!([{"source": {"a": 1}, "paths": ["a["]}]);
        let empty = json!([{"source": {"a": 1}, "paths": []}]);
        let wildcard = json!([{"source": {"a": 1}, "paths": ["*"]}]);
        let mixed_wildcard = json!([{"source": {"a": 1}, "paths": ["*", "a"]}]);
        let not_an_array = json!([{"source": {"a": 1}, "paths": "a"}]);
        let non_string = json!([{"source": {"a": 1}, "paths": [1]}]);
        let without_source = json!([{"paths": ["a"]}]);

        // Act
        let results = [
            run("$sha256", &invalid),
            run("$sha256", &empty),
            run("$sha256", &mixed_wildcard),
            run("$sha256", &not_an_array),
            run("$sha256", &non_string),
            run("$sha256", &without_source),
        ];
        let hashed_all = run("$sha256", &wildcard).expect("evaluates");

        // Assert
        assert!(results.iter().all(Result::is_err));
        assert!(hashed_all.as_str().is_some_and(|text| text.len() == 64));
    }

    #[test]
    fn the_pick_operator_keeps_only_the_declared_keys() {
        // Arrange
        let raw = json!({"from": {"a": 1, "b": 2}, "keys": ["a"]});

        // Act
        let picked = run("$pick", &raw).expect("evaluates");

        // Assert
        assert_eq!(picked, json!({"a": 1}));
    }

    #[test]
    fn conditional_and_logical_operators_check_their_arity() {
        // Arrange
        let cases = [
            ("$if", json!([true, 1])),
            ("$not", json!([true, false])),
            ("$eq", json!([1])),
            ("$lt", json!([1])),
            ("$coalesce", json!([])),
        ];

        // Act
        let results: Vec<Result<Value, ExprError>> = cases
            .iter()
            .map(|(operator, raw)| run(operator, raw))
            .collect();

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn the_conditional_operator_picks_the_matching_branch() {
        // Arrange
        let truthy = json!([true, "yes", "no"]);
        let falsy = json!([false, "yes", "no"]);

        // Act
        let taken = run("$if", &truthy).expect("evaluates");
        let skipped = run("$if", &falsy).expect("evaluates");

        // Assert
        assert_eq!(taken, json!("yes"));
        assert_eq!(skipped, json!("no"));
    }

    #[test]
    fn coalesce_returns_the_first_value_that_is_not_null() {
        // Arrange
        let with_value = json!([null, null, 3]);
        let all_null = json!([null, null]);

        // Act
        let found = run("$coalesce", &with_value).expect("evaluates");
        let fallback = run("$coalesce", &all_null).expect("evaluates");

        // Assert
        assert_eq!(found, json!(3));
        assert_eq!(fallback, json!(null));
    }

    #[test]
    fn the_numeric_conversions_report_their_arity_and_their_result() {
        // Arrange
        let cases = [
            ("$toNumber", json!(["2.5"]), json!(2.5)),
            ("$toInt", json!(["3.9"]), json!(3)),
            ("$toDecimal", json!(["2"]), json!("2")),
            ("$toString", json!([2]), json!("2")),
        ];

        // Act
        let results: Vec<Value> = cases
            .iter()
            .map(|(operator, raw, _)| run(operator, raw).expect("evaluates"))
            .collect();
        let wrong_arity = run("$toNumber", &json!([1, 2]));

        // Assert
        for ((_, _, expected), actual) in cases.iter().zip(results) {
            assert_eq!(&actual, expected);
        }
        assert!(wrong_arity.is_err());
    }

    #[test]
    fn the_text_operators_transform_their_argument() {
        // Arrange
        let upper = json!(["abc"]);
        let lower = json!(["ABC"]);
        let replace = json!(["a-b", "-", "+"]);
        let concat = json!(["a", 1]);
        let contains = json!(["abc", "b"]);

        // Act
        let uppercased = run("$upper", &upper).expect("evaluates");
        let lowercased = run("$lower", &lower).expect("evaluates");
        let replaced = run("$replace", &replace).expect("evaluates");
        let joined = run("$concat", &concat).expect("evaluates");
        let found = run("$contains", &contains).expect("evaluates");

        // Assert
        assert_eq!(uppercased, json!("ABC"));
        assert_eq!(lowercased, json!("abc"));
        assert_eq!(replaced, json!("a+b"));
        assert_eq!(joined, json!("a1"));
        assert_eq!(found, json!(true));
    }

    #[test]
    fn the_boolean_operators_reduce_their_arguments() {
        // Arrange
        let all_true = json!([true, 1, "x"]);
        let any_false = json!([false, 0, ""]);
        let negated = json!([false]);

        // Act
        let all = run("$all", &all_true).expect("evaluates");
        let any = run("$any", &any_false).expect("evaluates");
        let not = run("$not", &negated).expect("evaluates");

        // Assert
        assert_eq!(all, json!(true));
        assert_eq!(any, json!(false));
        assert_eq!(not, json!(true));
    }

    #[test]
    fn the_comparison_operators_compare_two_values() {
        // Arrange
        let cases = [
            ("$eq", json!([1, 1.0]), json!(true)),
            ("$neq", json!([1, 2]), json!(true)),
            ("$lt", json!([1, 2]), json!(true)),
            ("$lte", json!([2, 2]), json!(true)),
            ("$gt", json!([3, 2]), json!(true)),
            ("$gte", json!([2, 2]), json!(true)),
        ];

        // Act
        let results: Vec<Value> = cases
            .iter()
            .map(|(operator, raw, _)| run(operator, raw).expect("evaluates"))
            .collect();

        // Assert
        for ((_, _, expected), actual) in cases.iter().zip(results) {
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn numeric_predicates_preserve_integer_precision_above_the_js_safe_range() {
        let lower = json!(9_007_199_254_740_992_i64);
        let upper = json!(9_007_199_254_740_993_i64);
        let max = json!(i64::MAX);
        let below_max = json!(i64::MAX - 1);

        assert_eq!(
            run("$eq", &json!([lower, upper])).expect("compares"),
            json!(false)
        );
        assert_eq!(
            run("$lt", &json!([lower, upper])).expect("orders"),
            json!(true)
        );
        assert_eq!(
            run("$gt", &json!([max, below_max])).expect("orders"),
            json!(true)
        );
        assert_eq!(
            run(
                "$eq",
                &json!([{"nested": i64::MAX}, {"nested": i64::MAX - 1}])
            )
            .expect("compares nested values"),
            json!(false)
        );
    }

    #[test]
    fn an_unsupported_operator_is_rejected() {
        // Arrange
        let raw = json!([1]);

        // Act
        let result = run("$nope", &raw);

        // Assert
        assert_redacted_message(
            &result.expect_err("operator is unsupported"),
            "unsupported operator",
        );
    }

    #[test]
    fn merge_combines_every_object_in_order() {
        // Arrange
        let raw = json!([{"a": 1}, {"a": 2, "b": 3}]);

        // Act
        let merged = run("$merge", &raw).expect("evaluates");

        // Assert
        assert_eq!(merged, json!({"a": 2, "b": 3}));
    }

    #[test]
    fn sha256_digests_its_argument() {
        // Arrange
        let raw = json!(["abc"]);

        // Act
        let digest = run("$sha256", &raw).expect("evaluates");

        // Assert
        assert!(digest.as_str().is_some_and(|text| text.len() >= 64));
    }

    #[test]
    fn to_int_truncates_and_accepts_signed_values() {
        // Arrange
        let environment = Env::empty();

        // Act
        let truncated = OperatorEvaluator::evaluate_operator("$toInt", &json!(-12.9), &environment);

        // Assert
        assert_eq!(truncated.expect("converts"), json!(-12));
    }

    #[test]
    fn to_int_rejects_non_finite_and_out_of_range_values() {
        // Arrange
        let environment = Env::empty();

        // Act
        for value in [json!("NaN"), json!("Infinity"), json!("-Infinity")] {
            assert!(OperatorEvaluator::evaluate_operator("$toInt", &value, &environment).is_err());
        }

        // Assert
        assert!(
            OperatorEvaluator::evaluate_operator(
                "$toInt",
                &json!("9223372036854775808"),
                &environment
            )
            .is_err()
        );
    }

    #[test]
    fn logical_comparison_and_conversion_operators_return_expected_values() {
        let environment = Env::empty();

        // Arrange
        let input = json!({
            "all": [true, 1],
            "any": [false, "ready"],
            "not": false,
            "eq": [1, 1.0],
            "lt": [2, 3],
            "concat": ["flektor", "-", 2],
            "coalesce": [null, "", "fallback"],
            "replace": ["a-b", "-", "_"],
            "contains": ["flektor", "lek"],
            "upper": "ok",
            "lower": "OK",
            "string": 42,
            "decimal": 1
        });

        // Act
        let result = json!({
            "all": OperatorEvaluator::evaluate_operator("$all", &input["all"], &environment).unwrap(),
            "any": OperatorEvaluator::evaluate_operator("$any", &input["any"], &environment).unwrap(),
            "not": OperatorEvaluator::evaluate_operator("$not", &input["not"], &environment).unwrap(),
            "eq": OperatorEvaluator::evaluate_operator("$eq", &input["eq"], &environment).unwrap(),
            "lt": OperatorEvaluator::evaluate_operator("$lt", &input["lt"], &environment).unwrap(),
            "concat": OperatorEvaluator::evaluate_operator("$concat", &input["concat"], &environment).unwrap(),
            "coalesce": OperatorEvaluator::evaluate_operator("$coalesce", &input["coalesce"], &environment).unwrap(),
            "replace": OperatorEvaluator::evaluate_operator("$replace", &input["replace"], &environment).unwrap(),
            "contains": OperatorEvaluator::evaluate_operator("$contains", &input["contains"], &environment).unwrap(),
            "upper": OperatorEvaluator::evaluate_operator("$upper", &input["upper"], &environment).unwrap(),
            "lower": OperatorEvaluator::evaluate_operator("$lower", &input["lower"], &environment).unwrap(),
            "string": OperatorEvaluator::evaluate_operator("$toString", &input["string"], &environment).unwrap(),
            "decimal": OperatorEvaluator::evaluate_operator("$toDecimal", &input["decimal"], &environment).unwrap()
        });

        // Assert
        assert_eq!(
            result,
            json!({
                "all": true,
                "any": true,
                "not": true,
                "eq": true,
                "lt": true,
                "concat": "flektor-2",
                "coalesce": "fallback",
                "replace": "a_b",
                "contains": true,
                "upper": "OK",
                "lower": "ok",
                "string": "42",
                "decimal": 1
            })
        );
    }

    #[test]
    fn collection_and_object_operators_transform_values_and_report_invalid_shapes() {
        let environment = Env::empty();

        // Arrange
        let items = json!([{"value": 1}, {"value": 2}, {"value": 3}]);
        let source = json!({"name": "Ada", "role": "admin"});

        // Act
        let mapped = OperatorEvaluator::evaluate_operator(
            "$map",
            &json!({"from": items, "to": {"$concat": ["@item.value", "x"]}}),
            &environment,
        )
        .unwrap();
        let found = OperatorEvaluator::evaluate_operator(
            "$find",
            &json!({"from": items, "where": {"$eq": ["@item.value", 2]}}),
            &environment,
        )
        .unwrap();
        let filtered = OperatorEvaluator::evaluate_operator(
            "$filter",
            &json!({"from": items, "where": {"$gt": ["@item.value", 1]}}),
            &environment,
        )
        .unwrap();
        let picked = OperatorEvaluator::evaluate_operator(
            "$pick",
            &json!({"from": source, "keys": ["role", "missing"]}),
            &environment,
        )
        .unwrap();
        let merged = OperatorEvaluator::evaluate_operator(
            "$merge",
            &json!([{"a": 1}, {"b": 2}, {"a": 3}]),
            &environment,
        )
        .unwrap();

        // Assert
        assert_eq!(mapped, json!(["1x", "2x", "3x"]));
        assert_eq!(found, json!({"value": 2}));
        assert_eq!(filtered, json!([{"value": 2}, {"value": 3}]));
        assert_eq!(picked, json!({"role": "admin"}));
        assert_eq!(merged, json!({"a": 3, "b": 2}));
        assert!(OperatorEvaluator::evaluate_operator("$pick", &json!([]), &environment).is_err());
        assert!(OperatorEvaluator::evaluate_operator("$merge", &json!([]), &environment).is_err());
    }

    #[test]
    fn sha256_supports_canonical_and_projected_inputs() {
        let environment = Env::empty();

        // Arrange
        let source = json!({"user": {"id": 7, "name": "Ada"}, "ignored": true});

        // Act
        let projected = OperatorEvaluator::evaluate_operator(
            "$sha256",
            &json!({"source": source, "paths": ["user.id"]}),
            &environment,
        )
        .unwrap();
        let wildcard = OperatorEvaluator::evaluate_operator(
            "$sha256",
            &json!({"source": {"b": 2, "a": 1}, "paths": ["*"]}),
            &environment,
        )
        .unwrap();

        // Assert
        assert_eq!(projected.as_str().unwrap().len(), 64);
        assert_eq!(wildcard.as_str().unwrap().len(), 64);
        assert!(
            OperatorEvaluator::evaluate_operator(
                "$sha256",
                &json!({"source": source, "paths": []}),
                &environment
            )
            .is_err()
        );
        assert!(
            OperatorEvaluator::evaluate_operator(
                "$sha256",
                &json!({"source": source, "paths": ["*", "user.id"]}),
                &environment
            )
            .is_err()
        );
    }

    #[test]
    fn collection_aggregates_cover_empty_and_extended_shapes() {
        // Arrange
        let environment = Env::empty();
        let cases = [
            ("$count", json!([])),
            ("$sum", json!([])),
            ("$avg", json!([])),
            (
                "$sum",
                json!({"from": [1, 2, 3], "where": {"$gt": ["@item", 1]}, "select": "@item"}),
            ),
            ("$sum", json!([0.1, 0.2])),
            ("$avg", json!([0.1, 0.2])),
        ];

        // Act
        let values = cases.each_ref().map(|(operator, raw)| {
            OperatorEvaluator::evaluate_operator(operator, raw, &environment).expect(operator)
        });
        let mixed = OperatorEvaluator::evaluate_operator("$sum", &json!([1, "2"]), &environment);
        let wide = OperatorEvaluator::evaluate_operator(
            "$sum",
            &json!([9223372036854775807i64, 1]),
            &environment,
        );

        // Assert
        assert_eq!(
            values,
            [
                json!(0),
                json!(0),
                Value::Null,
                json!(5),
                json!(0.3),
                json!(0.15)
            ]
        );
        assert!(mixed.is_err());
        assert!(wide.is_ok());
    }

    #[test]
    fn collection_operators_are_stable() {
        // Arrange
        let environment = Env::empty();
        let cases = [
            ("$distinct", json!({"from": [2, 1, 2]})),
            ("$sort", json!({"from": [2, 1]})),
            ("$slice", json!({"from": [0, 1, 2], "start": 1, "count": 1})),
        ];

        // Act
        let values = cases.each_ref().map(|(operator, raw)| {
            OperatorEvaluator::evaluate_operator(operator, raw, &environment).expect(operator)
        });

        // Assert
        assert_eq!(values, [json!([2, 1]), json!([1, 2]), json!([1])]);
    }
}
