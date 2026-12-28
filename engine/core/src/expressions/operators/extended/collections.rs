use std::cmp::Ordering;
use std::collections::HashSet;

use serde_json::{Map, Number, Value};

use crate::{
    Env, EvaluationBudget, ExprError, ExpressionResolver, JsonValue, NumericReducer, OperatorId,
};
use flektor_contracts::domain::utils::MAX_ARRAY_ITEMS;

pub(super) fn needs_iteration_scope(id: OperatorId) -> bool {
    matches!(
        id,
        OperatorId::SumBy
            | OperatorId::AvgBy
            | OperatorId::MinBy
            | OperatorId::MaxBy
            | OperatorId::Partition
            | OperatorId::UniqueBy
            | OperatorId::Reduce
    )
}

pub(super) fn evaluate_raw(
    id: OperatorId,
    raw: &Value,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("operator requires an object"))?;
    let from = object
        .get("from")
        .ok_or_else(|| ExprError::msg("operator object is missing a required field"))?;
    let source =
        ExpressionResolver::resolve_inner_with_budget(from, environment, depth + 1, budget)?;
    let items = source
        .as_array()
        .ok_or_else(|| ExprError::msg("operator from field must resolve to an array"))?;
    check_items(id, items.len())?;
    match id {
        OperatorId::SumBy | OperatorId::AvgBy | OperatorId::MinBy | OperatorId::MaxBy => {
            let select = object
                .get("select")
                .ok_or_else(|| ExprError::msg("projected aggregate requires select"))?;
            let where_clause = object.get("where");
            let mut reducer = NumericReducer::new(id.name())?;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                if matches_filter(where_clause, &scoped, id.name(), depth, budget)? {
                    let value = ExpressionResolver::resolve_inner_with_budget(
                        select,
                        &scoped,
                        depth + 1,
                        budget,
                    )?;
                    reducer.add(value.as_ref())?;
                }
            }
            reducer.finish()
        }
        OperatorId::Partition => {
            let predicate = object
                .get("where")
                .ok_or_else(|| ExprError::msg("$partition requires where"))?;
            let mut matched = Vec::new();
            let mut unmatched = Vec::new();
            let mut bytes = br#"{"matched":[],"unmatched":[]}"#.len();
            for item in items {
                budget.charge_steps(1)?;
                let is_matched =
                    truthy_expression(predicate, item, environment, id.name(), depth, budget)?;
                let target_is_empty = if is_matched {
                    matched.is_empty()
                } else {
                    unmatched.is_empty()
                };
                let serialized = EvaluationBudget::serialized_size(item)?;
                bytes = bytes
                    .checked_add(serialized)
                    .and_then(|value| value.checked_add(usize::from(!target_is_empty)))
                    .ok_or(ExprError::OutputSizeOverflow)?;
                budget.ensure_output_bytes(bytes)?;
                if is_matched {
                    matched.push(item.clone());
                } else {
                    unmatched.push(item.clone());
                }
            }
            let mut output = Map::new();
            output.insert("matched".into(), Value::Array(matched));
            output.insert("unmatched".into(), Value::Array(unmatched));
            Ok(Value::Object(output))
        }
        OperatorId::UniqueBy => {
            let by = object
                .get("by")
                .ok_or_else(|| ExprError::msg("$uniqueBy requires by"))?;
            let mut output = Vec::new();
            let mut seen = HashSet::with_capacity(items.len());
            let mut bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let key =
                    ExpressionResolver::resolve_inner_with_budget(by, &scoped, depth + 1, budget)?;
                if seen.insert(canonical_key(key.as_ref())?) {
                    budget.ensure_output_array_append(&mut bytes, output.is_empty(), item)?;
                    output.push(item.clone());
                }
            }
            Ok(Value::Array(output))
        }
        OperatorId::Reduce => {
            let initial = object
                .get("initial")
                .ok_or_else(|| ExprError::msg("$reduce requires initial"))?;
            let expression = object
                .get("with")
                .ok_or_else(|| ExprError::msg("$reduce requires with"))?;
            let mut accumulator = ExpressionResolver::resolve_inner_with_budget(
                initial,
                environment,
                depth + 1,
                budget,
            )?
            .into_owned();
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item).with_accumulator(&accumulator);
                accumulator = ExpressionResolver::resolve_inner_with_budget(
                    expression,
                    &scoped,
                    depth + 1,
                    budget,
                )?
                .into_owned();
                budget.ensure_output_size(&accumulator)?;
            }
            Ok(accumulator)
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_resolved(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::Union | OperatorId::Intersect | OperatorId::Difference | OperatorId::Zip => {
            let (left, right) = pair(raw)?;
            evaluate_pair(id, left, right, budget)
        }
        OperatorId::Chunk => chunk(raw, budget),
        OperatorId::Range => range(raw, budget),
        OperatorId::SumBy | OperatorId::AvgBy | OperatorId::MinBy | OperatorId::MaxBy => {
            let items = source(raw, id)?;
            let selected = raw
                .as_object()
                .and_then(|fields| fields.get("select"))
                .ok_or_else(|| ExprError::msg("projected aggregate requires select"))?;
            let selected = selected
                .as_array()
                .ok_or_else(|| ExprError::msg("projected aggregate requires preselected values"))?;
            if items.len() != selected.len() {
                return Err(ExprError::msg(
                    "projected aggregate selection length differs",
                ));
            }
            let mut reducer = NumericReducer::new(id.name())?;
            for value in selected {
                reducer.add(value)?;
            }
            reducer.finish()
        }
        OperatorId::Partition => Err(ExprError::msg(
            "$partition requires a compiled expression plan",
        )),
        OperatorId::UniqueBy | OperatorId::Reduce => Err(ExprError::msg(
            "operator requires a compiled expression plan",
        )),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_pair(
    id: OperatorId,
    left: &Value,
    right: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let left = left
        .as_array()
        .ok_or_else(|| ExprError::msg("set operator requires arrays"))?;
    let right = right
        .as_array()
        .ok_or_else(|| ExprError::msg("set operator requires arrays"))?;
    check_items(id, left.len().max(right.len()))?;
    budget.charge_steps(left.len().saturating_add(right.len()))?;
    if id == OperatorId::Zip {
        return zip(left, right, budget);
    }
    let mut right_keys = HashSet::with_capacity(right.len());
    for value in right {
        right_keys.insert(canonical_key(value)?);
    }
    let mut seen = HashSet::with_capacity(left.len().saturating_add(right.len()));
    let mut selected = Vec::new();
    append_set_items(id, left, true, &right_keys, &mut seen, &mut selected)?;
    if id == OperatorId::Union {
        append_set_items(id, right, false, &right_keys, &mut seen, &mut selected)?;
    }
    if selected.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: id.name().into(),
            items: selected.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let mut output_bytes = 2usize;
    for value in &selected {
        let is_first = output_bytes == 2;
        budget.ensure_output_array_append(&mut output_bytes, is_first, value)?;
    }
    Ok(Value::Array(selected.into_iter().cloned().collect()))
}

pub(crate) fn unique_by_pairs(
    items: &[Value],
    keys: &[Value],
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    if items.len() != keys.len() {
        return Err(ExprError::msg(
            "$uniqueBy key count differs from source length",
        ));
    }
    let mut seen = HashSet::with_capacity(items.len());
    let mut selected = Vec::new();
    for (item, key) in items.iter().zip(keys) {
        if seen.insert(canonical_key(key)?) {
            selected.push(item);
        }
    }
    let mut output_bytes = 2usize;
    for value in &selected {
        let is_first = output_bytes == 2;
        budget.ensure_output_array_append(&mut output_bytes, is_first, value)?;
    }
    Ok(Value::Array(selected.into_iter().cloned().collect()))
}

fn append_set_items<'a>(
    id: OperatorId,
    values: &'a [Value],
    left_side: bool,
    right_keys: &HashSet<String>,
    seen: &mut HashSet<String>,
    selected: &mut Vec<&'a Value>,
) -> Result<(), ExprError> {
    for value in values {
        let key = canonical_key(value)?;
        let include = match id {
            OperatorId::Union => true,
            OperatorId::Intersect => left_side && right_keys.contains(&key),
            OperatorId::Difference => left_side && !right_keys.contains(&key),
            _ => false,
        };
        if include && seen.insert(key) {
            selected.push(value);
        }
    }
    Ok(())
}

pub(crate) fn projected_result(id: OperatorId, selected: &[Value]) -> Result<Value, ExprError> {
    let mut reducer = NumericReducer::new(id.name())?;
    for value in selected {
        reducer.add(value)?;
    }
    reducer.finish()
}

pub(crate) fn partition_values(
    items: &[Value],
    matches: &[bool],
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    if items.len() != matches.len() {
        return Err(ExprError::msg(
            "$partition predicate count differs from source length",
        ));
    }
    let mut matched = Vec::new();
    let mut unmatched = Vec::new();
    let mut output_bytes = br#"{"matched":[],"unmatched":[]}"#.len();
    for (item, matched_item) in items.iter().zip(matches) {
        let serialized = EvaluationBudget::serialized_size(item)?;
        output_bytes = output_bytes
            .checked_add(serialized)
            .and_then(|value| {
                let target_is_empty = if *matched_item {
                    matched.is_empty()
                } else {
                    unmatched.is_empty()
                };
                value.checked_add(usize::from(!target_is_empty))
            })
            .ok_or(ExprError::OutputSizeOverflow)?;
        budget.ensure_output_bytes(output_bytes)?;
        if *matched_item {
            matched.push(item.clone());
        } else {
            unmatched.push(item.clone());
        }
    }
    let mut output = Map::new();
    output.insert("matched".into(), Value::Array(matched));
    output.insert("unmatched".into(), Value::Array(unmatched));
    Ok(Value::Object(output))
}

fn chunk(raw: &Value, budget: &EvaluationBudget) -> Result<Value, ExprError> {
    let source = source(raw, OperatorId::Chunk)?;
    let size = raw
        .as_object()
        .and_then(|object| object.get("size"))
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| ExprError::msg("$chunk size must be a positive integer"))?;
    let count = source.len().div_ceil(size);
    if count > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$chunk".into(),
            items: count,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let mut output = Vec::with_capacity(count);
    let mut output_bytes = 2usize;
    for values in source.chunks(size) {
        let value = Value::Array(values.to_vec());
        budget.ensure_output_array_append(&mut output_bytes, output.is_empty(), &value)?;
        output.push(value);
    }
    Ok(Value::Array(output))
}

fn zip(left: &[Value], right: &[Value], budget: &EvaluationBudget) -> Result<Value, ExprError> {
    let count = left.len().min(right.len());
    if count > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$zip".into(),
            items: count,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let mut output = Vec::with_capacity(count);
    let mut output_bytes = 2usize;
    for (left, right) in left.iter().zip(right) {
        let pair = Value::Array(vec![left.clone(), right.clone()]);
        budget.ensure_output_array_append(&mut output_bytes, output.is_empty(), &pair)?;
        output.push(pair);
    }
    Ok(Value::Array(output))
}

fn range(raw: &Value, budget: &EvaluationBudget) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$range requires an object"))?;
    let start = integer(object.get("start"))?;
    let end = integer(object.get("end"))?;
    let step = match object.get("step") {
        Some(value) => integer(Some(value))?,
        None => 1,
    };
    if step == 0 {
        return Err(ExprError::msg("$range step must be nonzero"));
    }
    let distance = match (step > 0, start.cmp(&end)) {
        (true, Ordering::Less) => i128::from(end) - i128::from(start),
        (false, Ordering::Greater) => i128::from(start) - i128::from(end),
        _ => 0,
    };
    let stride = i128::from(step).abs();
    let count = (distance + stride - 1) / stride;
    if count > MAX_ARRAY_ITEMS as i128 {
        return Err(ExprError::CollectionTooLarge {
            operator: "$range".into(),
            items: usize::try_from(count).unwrap_or(usize::MAX),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let count = usize::try_from(count).map_err(|_| ExprError::OutputSizeOverflow)?;
    let mut output_bytes = 2usize;
    let mut current = i128::from(start);
    for index in 0..count {
        output_bytes = output_bytes
            .checked_add(current.to_string().len())
            .and_then(|bytes| bytes.checked_add(usize::from(index > 0)))
            .ok_or(ExprError::OutputSizeOverflow)?;
        current += i128::from(step);
    }
    budget.ensure_output_bytes(output_bytes)?;
    let mut values = Vec::with_capacity(count);
    current = i128::from(start);
    for _ in 0..count {
        let value = i64::try_from(current).map_err(|_| ExprError::NumericOverflow)?;
        values.push(Value::Number(Number::from(value)));
        current += i128::from(step);
    }
    Ok(Value::Array(values))
}

fn source(raw: &Value, id: OperatorId) -> Result<&[Value], ExprError> {
    let source = raw
        .as_object()
        .and_then(|object| object.get("from"))
        .and_then(Value::as_array)
        .ok_or_else(|| ExprError::msg("operator from field must be an array"))?;
    check_items(id, source.len())?;
    Ok(source)
}

fn pair(raw: &Value) -> Result<(&Value, &Value), ExprError> {
    match raw.as_array().map(Vec::as_slice) {
        Some([left, right]) => Ok((left, right)),
        _ => Err(ExprError::msg("operator requires two array arguments")),
    }
}

fn integer(value: Option<&Value>) -> Result<i64, ExprError> {
    value
        .and_then(Value::as_number)
        .and_then(|number| {
            number
                .as_i64()
                .or_else(|| number.as_u64().and_then(|value| i64::try_from(value).ok()))
        })
        .ok_or_else(|| ExprError::msg("operator requires a signed 64-bit integer"))
}

fn canonical_key(value: &Value) -> Result<String, ExprError> {
    serde_json::to_string(&JsonValue::canonicalize_json(value))
        .map_err(|_| ExprError::msg("canonical key serialization failed"))
}

fn matches_filter(
    filter: Option<&Value>,
    environment: &Env<'_>,
    operator: &'static str,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<bool, ExprError> {
    filter
        .map(|condition| {
            ExpressionResolver::resolve_inner_with_budget(condition, environment, depth + 1, budget)
                .and_then(|value| ExpressionResolver::strict_truthy(environment, operator, &value))
        })
        .transpose()
        .map(|value| value.unwrap_or(true))
}

fn truthy_expression(
    expression: &Value,
    item: &Value,
    environment: &Env<'_>,
    operator: &'static str,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<bool, ExprError> {
    ExpressionResolver::resolve_inner_with_budget(
        expression,
        &environment.with_item(item),
        depth + 1,
        budget,
    )
    .and_then(|value| ExpressionResolver::strict_truthy(environment, operator, &value))
}

fn check_items(id: OperatorId, count: usize) -> Result<(), ExprError> {
    if count > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: id.name().to_string(),
            items: count,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proptest::prelude::*;
    use serde_json::{Value, json};

    use super::{evaluate_pair, range};
    use crate::{EvaluationBudget, EvaluationLimits, OperatorId};

    fn budget() -> EvaluationBudget {
        EvaluationBudget::new(EvaluationLimits::default()).expect("budget")
    }

    #[test]
    fn set_operations_are_ordered_and_idempotent() {
        let values = json!([1, 2, 2]);
        assert_eq!(
            evaluate_pair(OperatorId::Union, &values, &values, &mut budget()).expect("union"),
            json!([1, 2])
        );
        assert_eq!(
            evaluate_pair(
                OperatorId::Intersect,
                &json!([3, 2, 1]),
                &json!([1, 2]),
                &mut budget(),
            )
            .expect("intersection"),
            json!([2, 1])
        );
        assert_eq!(
            evaluate_pair(
                OperatorId::Difference,
                &json!([3, 2, 1]),
                &json!([1, 2]),
                &mut budget(),
            )
            .expect("difference"),
            json!([3])
        );
    }

    #[test]
    fn range_is_half_open_and_does_not_overflow_after_its_last_value() {
        assert_eq!(
            range(
                &json!({"start": 9223372036854775806_i64, "end": 9223372036854775807_i64, "step": 2}),
                &budget(),
            )
            .expect("range"),
            json!([9223372036854775806_i64])
        );
        assert_eq!(
            range(&json!({"start": 5, "end": 0, "step": -2}), &budget()).expect("descending"),
            json!([5, 3, 1])
        );
    }

    fn members(value: &Value) -> BTreeSet<i64> {
        value
            .as_array()
            .expect("set result is an array")
            .iter()
            .map(|item| item.as_i64().expect("generated set item is an integer"))
            .collect()
    }

    proptest! {
        #[test]
        fn set_operators_obey_membership_identities(
            left_values in prop::collection::vec(-32_i64..32, 0..48),
            right_values in prop::collection::vec(-32_i64..32, 0..48),
        ) {
            let left = json!(left_values);
            let right = json!(right_values);
            let left_members = left_values.iter().copied().collect::<BTreeSet<_>>();
            let right_members = right_values.iter().copied().collect::<BTreeSet<_>>();

            let union = evaluate_pair(OperatorId::Union, &left, &right, &mut budget())
                .expect("union evaluates");
            let intersection = evaluate_pair(OperatorId::Intersect, &left, &right, &mut budget())
                .expect("intersection evaluates");
            let difference = evaluate_pair(OperatorId::Difference, &left, &right, &mut budget())
                .expect("difference evaluates");

            prop_assert_eq!(members(&union), left_members.union(&right_members).copied().collect());
            prop_assert_eq!(members(&intersection), left_members.intersection(&right_members).copied().collect());
            prop_assert_eq!(members(&difference), left_members.difference(&right_members).copied().collect());
        }
    }
}
